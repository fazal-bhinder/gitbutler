//! Repository invalidations and demand-driven status snapshots backed by Gix.
#![deny(unsafe_code)]

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    time::{Duration, Instant},
};

use anyhow::{Context as _, Result};
use gix::{
    notify::{Changes, InvalidationPath, Outcome, RepositoryMonitor, plumbing::WatchPool},
    status::{
        WorktreeStatusHandle,
        monitor::{Options, Refresh},
    },
};
use tokio::sync::{mpsc, oneshot};

mod events;

pub use events::{Checkout, Event, FileMonitorHandle, GitChanges, spawn};

/// A checkout's identity across changes to its Git directory.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum CheckoutId {
    /// The checkout that started the monitor.
    Primary,
    /// An additional checkout's Git worktree ID.
    Linked(gix::bstr::BString),
}

/// Work requested by the application. Dropping every sender stops the monitor.
pub enum Request {
    /// Reconcile project-wide subscriptions before a load's snapshot requests.
    ReconcileSubscriptions,
    /// Keep status for these open panes even when clean. Release handles for panes that closed.
    /// Filesystem subscriptions continue independently.
    SetCheckouts(Vec<CheckoutId>),
    /// Read status for a pane or the navigator, retaining the handle if dirty or in use by a pane.
    Snapshot {
        /// The checkout whose status is requested.
        checkout: CheckoutId,
        /// Extra invalidation supplied by the caller.
        refresh: StatusRefresh,
        /// Receives a snapshot that may include entry errors. Collection failures schedule a reload.
        response: oneshot::Sender<StatusResult>,
    },
}

pub type StatusResult = Result<Refresh>;
type Reply = (oneshot::Sender<StatusResult>, StatusResult);

/// How to refresh a snapshot in addition to consuming pending filesystem notifications.
pub enum StatusRefresh {
    /// Use the invalidations collected by the monitor.
    Pending,
    /// Include changes known to the caller.
    Scoped(Changes),
    /// Invalidate the entire snapshot for this checkout.
    Full,
}

/// A project monitor with on-demand status for its checkouts and GitButler's refresh signals.
///
/// Construct this off the UI thread, then run it on a Tokio runtime. Notification service
/// continues while status consumers are hidden; status refreshes run only on request.
pub struct FileMonitor<F> {
    repository: RepositoryMonitor,
    selector: F,
    open_at: PathBuf,
    open_options: gix::open::Options,
    status_options: fn(&gix::Repository) -> Result<Options>,
    sentinel_references: bool,
    status: HashMap<CheckoutId, WorktreeStatusHandle>,
    checkouts: HashSet<CheckoutId>,
    status_retries: HashMap<CheckoutId, Instant>,
    reconcile: bool,
    retry: Option<SubscriptionRetry>,
}

struct SubscriptionRetry {
    at: Instant,
    block_service: bool,
}

// Cancellation while waiting for events must not join native watcher threads on the executor.
struct IdleMonitor<F: Send + 'static> {
    monitor: Option<FileMonitor<F>>,
    runtime: tokio::runtime::Handle,
}

impl<F: Send + 'static> Drop for IdleMonitor<F> {
    fn drop(&mut self) {
        if let Some(monitor) = self.monitor.take() {
            self.runtime.spawn_blocking(move || monitor.shutdown());
        }
    }
}

impl<F> FileMonitor<F> {
    fn shutdown(self) {
        let pool = self.repository.options().watch_pool.clone();
        let _removals = pool.as_ref().map(WatchPool::defer_removals);
        drop(self);
    }
}

impl<F> FileMonitor<F>
where
    F: FnMut(&gix::Repository) -> Result<Option<Vec<PathBuf>>> + Send + 'static,
{
    /// Resolve coverage and GitButler's signal paths, performing filesystem work.
    /// Coverage and timing use `notifications`. The selector supplies the worktree filter, and
    /// GitButler supplies the additional signal paths.
    /// Status options are read again for each requested checkout to follow submodule configuration.
    pub fn new(
        repo: &gix::Repository,
        notifications: gix::notify::Options,
        status_options: fn(&gix::Repository) -> Result<Options>,
        selector: F,
    ) -> Result<Self> {
        Self::new_with_sentinel(repo, notifications, status_options, selector, true)
    }

    fn new_with_sentinel(
        repo: &gix::Repository,
        notifications: gix::notify::Options,
        status_options: fn(&gix::Repository) -> Result<Options>,
        mut selector: F,
        sentinel_references: bool,
    ) -> Result<Self> {
        let options =
            repository_options(repo, selector(repo)?, notifications, sentinel_references)?;
        let repository = repo.monitor(options)?;
        let layout = repository.layout();
        Ok(Self {
            open_at: layout.worktree.as_ref().unwrap_or(&layout.git_dir).clone(),
            repository,
            selector,
            open_options: repo.open_options().clone_without_trust(),
            status_options,
            sentinel_references,
            status: HashMap::new(),
            checkouts: HashSet::new(),
            status_retries: HashMap::new(),
            reconcile: false,
            retry: None,
        })
    }

    /// Drive native notifications and application requests until every sender is dropped.
    /// Watch repair belongs to Gix; the application must request status again after a failure.
    pub async fn run(
        self,
        requests: mpsc::UnboundedReceiver<Request>,
        on_change: impl FnMut(Outcome),
        on_status_retry: impl FnMut(CheckoutId),
    ) -> Result<()> {
        self.run_with(
            requests,
            |_, outcome| outcome,
            on_change,
            on_status_retry,
            Duration::ZERO,
        )
        .await
    }

    async fn run_with<T: Send + 'static>(
        self,
        mut requests: mpsc::UnboundedReceiver<Request>,
        mut process: impl FnMut(&RepositoryMonitor, Outcome) -> T + Send + 'static,
        mut on_change: impl FnMut(T),
        mut on_status_retry: impl FnMut(CheckoutId),
        debounce: Duration,
    ) -> Result<()> {
        let mut idle = IdleMonitor {
            monitor: Some(self),
            runtime: tokio::runtime::Handle::current(),
        };
        let mut request = None;
        loop {
            let (next, next_process, outcome, reply) = tokio::task::spawn_blocking(move || {
                let monitor = idle.monitor.as_mut().expect("worker owns the monitor");
                let (outcome, reply) = monitor.service(request);
                let outcome = process(&monitor.repository, outcome);
                (idle, process, outcome, reply)
            })
            .await
            .context("servicing GitButler's repository monitor")?;
            idle = next;
            process = next_process;
            on_change(outcome);
            if let Some((response, result)) = reply {
                response.send(result).ok();
            }
            let monitor = idle.monitor.as_mut().expect("worker returned the monitor");
            request = None;
            if monitor.reconcile
                && monitor.retry.is_none()
                && !monitor.repository.is_primary_missing()
            {
                continue;
            }
            tokio::select! {
                received = requests.recv() => match received {
                    Some(next) => request = Some(next),
                    None => break,
                },
                _ = wait_until(monitor.retry.as_ref().map(|retry| retry.at)) => {},
                _ = wait_until(monitor.status_retries.values().copied().min()) => {
                    let now = Instant::now();
                    monitor.status_retries.retain(|checkout, at| {
                        if *at > now {
                            return true;
                        }
                        on_status_retry(checkout.clone());
                        false
                    });
                }
                _ = async {
                    monitor.repository.ready_with_status_async(monitor.status.values()).await;
                    if !debounce.is_zero() {
                        tokio::time::sleep(debounce).await;
                    }
                }, if !monitor.blocked() => {},
            }
        }
        if let Some(monitor) = idle.monitor.take() {
            tokio::task::spawn_blocking(move || monitor.shutdown())
                .await
                .context("shutting down GitButler's repository monitor")?;
        }
        Ok(())
    }

    fn blocked(&self) -> bool {
        self.retry.as_ref().is_some_and(|retry| retry.block_service)
    }

    fn service(&mut self, request: Option<Request>) -> (Outcome, Option<Reply>) {
        let pool = self.repository.options().watch_pool.clone();
        let removals = pool.as_ref().map(WatchPool::defer_removals);
        match &request {
            Some(Request::SetCheckouts(selected)) => {
                let next: HashSet<_> = selected.iter().cloned().collect();
                self.status
                    .retain(|id, _| !self.checkouts.contains(id) || next.contains(id));
                self.checkouts = next;
            }
            Some(Request::ReconcileSubscriptions) => {
                self.reconcile = true;
                self.retry = None;
            }
            _ => {}
        }
        let mut outcome = self.service_repository();
        if outcome.primary.is_some() {
            self.status_retries.clear();
            self.reconcile = true;
            self.retry = None;
        }
        self.reconcile |= outcome.changes.configuration || outcome.changes.layout;
        self.status.retain(|_, handle| !handle.is_closed());
        drop(removals);

        if let Some(Request::Snapshot {
            checkout,
            refresh,
            response,
        }) = request
            && !response.is_closed()
        {
            let result = self.snapshot(&checkout, refresh, &response);
            self.status_retries.remove(&checkout);
            if result.is_err() && !self.repository.is_primary_missing() {
                // Failures opening a checkout or reading its options predate a Gix handle.
                let now = Instant::now();
                let at = self
                    .retry
                    .as_ref()
                    .map(|retry| retry.at)
                    .or_else(|| {
                        self.status
                            .get(&checkout)?
                            .refresh_failure()
                            .map(|failure| failure.retry_at)
                    })
                    .filter(|at| *at > now)
                    .unwrap_or(now + self.repository.options().retry_interval);
                self.status_retries.insert(checkout, at);
            }
            outcome.coverage = self.repository.coverage_with_status(self.status.values());
            return (outcome, Some((response, result)));
        }
        (outcome, None)
    }

    fn service_repository(&mut self) -> Outcome {
        let open = || gix::open_opts(&self.open_at, self.open_options.clone_without_trust());
        let mut reopened = None;
        let mut error = None;
        if self.reconcile
            && !self.repository.is_primary_missing()
            && self
                .retry
                .as_ref()
                .is_none_or(|retry| retry.at <= Instant::now())
        {
            let prepared = (|| -> Result<()> {
                let repo = reopened.insert(open()?);
                let options = repository_options(
                    repo,
                    (self.selector)(repo)?,
                    Default::default(),
                    self.sentinel_references,
                )?;
                self.repository
                    .update_subscriptions(options.worktree_filter, options.additional_paths)?;
                Ok(())
            })();
            match prepared {
                Ok(()) => {
                    self.reconcile = false;
                    self.retry = None;
                }
                Err(err) => {
                    error = Some(gix::Error::from_boxed(err.into_boxed_dyn_error()));
                    self.retry = Some(SubscriptionRetry {
                        at: Instant::now() + self.repository.options().retry_interval,
                        // A missing repository needs native service to rediscover it. A failed
                        // selection must not open an index that may have been archived.
                        block_service: reopened.is_some(),
                    });
                }
            }
        }
        let mut outcome = if self.blocked() {
            Outcome {
                coverage: self.repository.coverage_with_status(self.status.values()),
                ..Outcome::default()
            }
        } else {
            self.repository.service_with_status(
                Instant::now(),
                || reopened.take().map_or_else(open, Ok),
                self.status.values_mut(),
            )
        };
        outcome.errors.extend(error);
        outcome
    }

    fn snapshot(
        &mut self,
        checkout: &CheckoutId,
        refresh: StatusRefresh,
        response: &oneshot::Sender<StatusResult>,
    ) -> StatusResult {
        // Record explicit writes even if reopening the checkout fails. New handles start full.
        if let Some(handle) = self.status.get_mut(checkout) {
            match refresh {
                StatusRefresh::Pending => {
                    if let Some(failure) = handle.refresh_failure()
                        && failure.retry_at > Instant::now()
                    {
                        anyhow::bail!("{}", failure.message);
                    }
                }
                StatusRefresh::Scoped(changes) => handle.invalidate_changes(&changes),
                StatusRefresh::Full => handle.invalidate(),
            }
        }
        anyhow::ensure!(
            !self.repository.is_primary_missing(),
            "the primary Git directory is missing"
        );
        anyhow::ensure!(
            self.retry.is_none(),
            "status refresh waits for subscription selection to recover"
        );
        let layout = match checkout {
            CheckoutId::Primary => self.repository.layout(),
            CheckoutId::Linked(id) => self
                .repository
                .worktree_by_id(Some(id.as_ref()))?
                .with_context(|| format!("linked worktree {id:?} is not monitored"))?,
        };
        let repo = self.repository.open_worktree(&layout.git_dir)?;
        let options = (self.status_options)(&repo)?;
        let handle = match self.status.entry(checkout.clone()) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                let handle = entry.into_mut();
                handle.set_options(options);
                handle
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(self.repository.worktree_status(&repo, options)?)
            }
        };
        let result = handle.refresh(&repo, || response.is_closed())?;
        if !self.checkouts.contains(checkout) && result.snapshot().is_clean() {
            self.status.remove(checkout);
        }
        Ok(result)
    }
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => std::future::pending().await,
    }
}

fn repository_options(
    repo: &gix::Repository,
    mut worktree_filter: Option<Vec<PathBuf>>,
    options: gix::notify::Options,
    sentinel_references: bool,
) -> Result<gix::notify::Options> {
    let sentinel = but_project_handle::REFRESH_SENTINEL_FILE;
    if let Some(paths) = &mut worktree_filter {
        paths.sort();
        paths.dedup();
    }
    let full = Changes {
        references: true,
        layout: true,
        ..Changes::default()
    };
    Ok(gix::notify::Options {
        all_worktrees: true,
        worktree_filter,
        additional_paths: vec![
            InvalidationPath {
                path: but_project_handle::gitbutler_storage_path(repo)?.join(sentinel),
                changes: Changes {
                    references: sentinel_references,
                    ..full.clone()
                },
            },
            InvalidationPath {
                path: repo.git_dir().join("GB_FLUSH"),
                changes: full,
            },
            InvalidationPath {
                path: repo.git_dir().join("logs/HEAD"),
                changes: Changes {
                    references: true,
                    ..Changes::default()
                },
            },
        ],
        ..options
    })
}

/// Watch all unarchived registrations, including ones whose checkouts are unavailable.
pub fn active_worktree_filter(repo: &gix::Repository) -> Result<Option<Vec<PathBuf>>> {
    let mut db =
        but_db::DbHandle::new_in_directory(but_project_handle::gitbutler_storage_path(repo)?)?;
    Ok(Some(but_db::worktrees::active_worktree_git_dirs(
        repo, &mut db,
    )?))
}
