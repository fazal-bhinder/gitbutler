//! Adapt gix repository notifications to GitButler's live refresh events.
//!
//! Consumers calculate their own status, diffs and hunk assignments when they need them.
#![deny(unsafe_code)]

use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};

use anyhow::{Result, anyhow};
use but_ctx::{Context, ThreadSafeContext};
use but_project_handle::{REFRESH_SENTINEL_FILE, process_sentinel_token};
use gix::{
    bstr::BString,
    notify::{
        Changes, InvalidationPath, Options, Outcome, RepositoryMonitor, Scope, WorktreeChange,
    },
};
use tokio::sync::mpsc;

/// The checkout whose state needs to be refreshed.
#[derive(Debug)]
pub enum Checkout {
    Main,
    Linked(BString),
}

/// An invalidation for the repository or one of its checkouts.
#[derive(Debug)]
pub enum Event {
    Git(GitChanges),
    /// Paths and their descendants are checkout-relative. Empty means refresh the entire checkout.
    Worktree(Checkout, Vec<PathBuf>),
}

/// Metadata invalidations used by the desktop clients and TUI.
#[derive(Debug, Default)]
pub struct GitChanges {
    /// HEAD attached, detached, or switched branches in the primary checkout.
    pub head: bool,
    /// The new commit when the primary checkout's HEAD moved.
    pub head_commit: Option<gix::ObjectId>,
    /// A fetch wrote FETCH_HEAD in the primary checkout.
    pub fetch: bool,
    /// Refs, worktree registrations, or the GitButler refresh sentinel may have changed.
    pub workspace: bool,
}

/// Drop this handle to stop watching.
pub struct FileMonitorHandle {
    wake: mpsc::Sender<()>,
}

impl FileMonitorHandle {
    /// Service pending notifications and recheck HEAD, FETCH_HEAD and the refresh sentinel.
    /// This queues a check without waiting for event delivery.
    pub fn flush(&self) -> Result<()> {
        match self.wake.try_send(()) {
            Ok(()) | Err(mpsc::error::TrySendError::Full(())) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(())) => Err(anyhow!("file monitor stopped")),
        }
    }
}

/// Watch the primary checkout and its active linked worktrees on the current Tokio runtime.
/// Keep the handle alive and consume events until the receiver closes. Clients that need
/// computed diffs and hunk assignments can use the gitbutler-watcher adapter.
pub fn spawn(ctx: &Context) -> Result<(FileMonitorHandle, mpsc::UnboundedReceiver<Event>)> {
    let (out, events) = mpsc::unbounded_channel();
    let checkout = Arc::new(ctx.workdir_or_gitdir()?);
    let (mut monitor, state) = prepare(ctx, out)?;
    let (wake, mut wake_rx) = mpsc::channel(1);
    tokio::spawn(async move {
        let mut state = state;
        let mut flush = false;
        loop {
            let checkout = checkout.clone();
            let result = monitor
                .service_async_with(
                    Instant::now(),
                    move || gix::open(checkout.as_path()),
                    move |monitor, outcome| {
                        state.publish(monitor, outcome, flush);
                        state
                    },
                )
                .await;
            match result {
                Ok((next_monitor, next_state)) => {
                    monitor = next_monitor;
                    state = next_state;
                }
                Err(err) => {
                    tracing::warn!(%err, "file monitor stopped");
                    return;
                }
            }
            flush = tokio::select! {
                // Batch worktree events before downstream status computations.
                _ = async {
                    monitor.ready_async().await;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                } => false,
                wake = wake_rx.recv() => {
                    if wake.is_none() {
                        break;
                    }
                    true
                }
                _ = state.out.closed() => break,
            };
        }
        if let Err(err) = monitor.shutdown_async().await {
            tracing::warn!(%err, "could not shut down file monitor");
        }
    });
    Ok((FileMonitorHandle { wake }, events))
}

fn prepare(ctx: &Context, out: mpsc::UnboundedSender<Event>) -> Result<(RepositoryMonitor, State)> {
    let repo = ctx.repo.get()?;
    let sentinel = ctx.project_data_dir.join(REFRESH_SENTINEL_FILE);
    let state = State {
        head: head(&repo).ok(),
        fetch_stamp: stamp(&repo.git_dir().join("FETCH_HEAD")),
        sentinel_stamp: stamp(&sentinel),
        sentinel,
        ctx: ctx.to_sync(),
        out,
    };
    let worktree_filter = linked_git_dirs(repo.common_dir(), ctx).unwrap_or_else(|err| {
        tracing::warn!(%err, "could not select linked worktrees to watch");
        Vec::new()
    });
    let monitor = repo.monitor(Options {
        all_worktrees: true,
        worktree_filter: Some(worktree_filter),
        additional_paths: vec![InvalidationPath {
            path: state.sentinel.clone(),
            // A sentinel write can change which worktrees are archived.
            changes: Changes {
                layout: true,
                ..Default::default()
            },
        }],
        ..Default::default()
    })?;
    Ok((monitor, state))
}

struct State {
    head: Option<(Option<gix::refs::FullName>, Option<gix::ObjectId>)>,
    fetch_stamp: Option<(SystemTime, u64)>,
    sentinel_stamp: Option<(SystemTime, u64)>,
    sentinel: PathBuf,
    ctx: ThreadSafeContext,
    out: mpsc::UnboundedSender<Event>,
}

impl State {
    fn publish(&mut self, monitor: &mut RepositoryMonitor, outcome: Outcome, flush: bool) {
        for err in outcome.errors {
            tracing::warn!(%err, "repository watch error");
        }
        if monitor.is_primary_missing() {
            return;
        }

        let changes = outcome.changes;
        let mut git = GitChanges {
            workspace: changes.references || outcome.primary.is_some(),
            ..Default::default()
        };
        if flush || git.workspace {
            let fetch = stamp(&monitor.layout().git_dir.join("FETCH_HEAD"));
            git.fetch = fetch.is_some() && self.fetch_stamp != fetch;
            self.fetch_stamp = fetch;
            match monitor
                .open_worktree(&monitor.layout().git_dir)
                .and_then(|repo| head(&repo))
            {
                Ok((name, id)) => {
                    git.head = self.head.as_ref().is_none_or(|(old, _)| *old != name);
                    git.head_commit =
                        id.filter(|id| self.head.as_ref().and_then(|(_, old)| *old) != Some(*id));
                    self.head = Some((name, id));
                }
                Err(err) => tracing::debug!(%err, "could not resolve watched HEAD"),
            }
        }
        let mut refresh_selection = changes.layout || outcome.primary.is_some();
        if flush || refresh_selection {
            let sentinel = stamp(&self.sentinel);
            let changed = self.sentinel_stamp != sentinel;
            git.workspace |= changed
                && fs::read_to_string(&self.sentinel)
                    .map_or(true, |contents| contents.trim() != process_sentinel_token());
            self.sentinel_stamp = sentinel;
            refresh_selection |= changed;
        }
        if refresh_selection {
            let update = linked_git_dirs(
                monitor.layout().common_dir.as_path(),
                &self.ctx.clone().into_thread_local(),
            )
            .and_then(|dirs| {
                monitor
                    .update_subscriptions(Some(dirs), monitor.options().additional_paths.clone())?;
                Ok(())
            });
            if let Err(err) = update {
                tracing::warn!(%err, "could not update linked worktrees to watch");
            }
        }
        git.workspace |= outcome
            .other_worktrees
            .iter()
            .any(|worktree| match &worktree.kind {
                WorktreeChange::Changed(changes) => {
                    changes.references || changes.layout || changes.operations
                }
                WorktreeChange::Added | WorktreeChange::Moved { .. } | WorktreeChange::Removed => {
                    true
                }
            });
        if git.workspace || git.fetch || git.head || git.head_commit.is_some() {
            let _ = self.out.send(Event::Git(git));
        }
        publish_worktree(&self.out, Checkout::Main, changes);

        for worktree in outcome.other_worktrees {
            let Ok(Some(name)) = worktree.worktree_id() else {
                continue;
            };
            let checkout = Checkout::Linked(name.to_owned());
            let changes = match worktree.kind {
                WorktreeChange::Changed(changes) => changes,
                // Gix requires a fresh baseline when it installs or replaces checkout watches.
                WorktreeChange::Added | WorktreeChange::Moved { .. } => Changes::all_worktree(),
                WorktreeChange::Removed => continue,
            };
            publish_worktree(&self.out, checkout, changes);
        }
    }
}

fn publish_worktree(out: &mpsc::UnboundedSender<Event>, checkout: Checkout, changes: Changes) {
    let paths = match (changes.worktree, changes.index) {
        (Some(Scope::Paths(paths)), false) => paths
            .into_iter()
            .map(|change| gix::path::from_bstring(change.path))
            .collect::<Result<Vec<_>, _>>()
            .unwrap_or_default(),
        (Some(Scope::All), _) | (_, true) => Vec::new(),
        (None, false) => return,
    };
    let _ = out.send(Event::Worktree(checkout, paths));
}

fn linked_git_dirs(common_dir: &Path, ctx: &Context) -> Result<Vec<PathBuf>> {
    let registrations = common_dir.join("worktrees");
    let mut dirs = ctx
        .worktrees_with_state()?
        .into_iter()
        .filter(|worktree| !worktree.archived)
        .map(|worktree| Ok(registrations.join(gix::path::from_bstring(worktree.name)?)))
        .collect::<Result<Vec<_>>>()?;
    dirs.sort();
    Ok(dirs)
}

fn head(
    repo: &gix::Repository,
) -> gix::Result<(Option<gix::refs::FullName>, Option<gix::ObjectId>)> {
    let head = repo.head()?;
    Ok((
        head.referent_name().map(ToOwned::to_owned),
        head.id().map(|id| id.detach()),
    ))
}

fn stamp(path: &Path) -> Option<(SystemTime, u64)> {
    let metadata = path.metadata().ok()?;
    Some((metadata.modified().ok()?, metadata.len()))
}

#[cfg(test)]
mod tests;
