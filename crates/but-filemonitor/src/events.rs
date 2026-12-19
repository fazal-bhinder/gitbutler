use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use anyhow::Result;
use but_ctx::Context;
use but_project_handle::{REFRESH_SENTINEL_FILE, process_sentinel_token};
use gix::{
    bstr::BString,
    notify::{Changes, Outcome, RepositoryMonitor, Scope, WorktreeChange},
};
use tokio::sync::mpsc;

use crate::{FileMonitor, Request, active_worktree_filter};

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
    _requests: mpsc::UnboundedSender<Request>,
}

/// Watch the primary checkout and its active linked worktrees on the current Tokio runtime.
/// Keep the handle alive and consume events until the receiver closes. Clients that need
/// computed diffs and hunk assignments can use the gitbutler-watcher adapter.
pub fn spawn(ctx: &Context) -> Result<(FileMonitorHandle, mpsc::UnboundedReceiver<Event>)> {
    let repo = ctx.repo.get()?;
    let monitor = FileMonitor::new_with_sentinel(
        &repo,
        gix::notify::Options {
            watch_pool: Some(Default::default()),
            ..Default::default()
        },
        |_| Ok(Default::default()),
        active_worktree_filter,
        false,
    )?;
    let (out, events) = mpsc::unbounded_channel();
    let mut state = State::new(&repo, out.clone())?;
    let (requests, requested) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        tokio::select! {
            result = monitor.run_with(
                requested,
                move |monitor, outcome| state.publish(monitor, outcome),
                |()| {},
                |_| {},
                Duration::from_millis(100),
            ) => {
                if let Err(err) = result {
                    tracing::warn!(%err, "file monitor stopped");
                }
            }
            _ = out.closed() => {}
        }
    });
    Ok((
        FileMonitorHandle {
            _requests: requests,
        },
        events,
    ))
}

struct State {
    head: Option<(Option<gix::refs::FullName>, Option<gix::ObjectId>)>,
    fetch_stamp: Option<(SystemTime, u64)>,
    sentinel_stamp: Option<(SystemTime, u64)>,
    sentinel: PathBuf,
    out: mpsc::UnboundedSender<Event>,
}

impl State {
    fn new(repo: &gix::Repository, out: mpsc::UnboundedSender<Event>) -> Result<Self> {
        let sentinel =
            but_project_handle::gitbutler_storage_path(repo)?.join(REFRESH_SENTINEL_FILE);
        Ok(Self {
            head: head(repo).ok(),
            fetch_stamp: stamp(&repo.git_dir().join("FETCH_HEAD")),
            sentinel_stamp: stamp(&sentinel),
            sentinel,
            out,
        })
    }

    fn publish(&mut self, monitor: &RepositoryMonitor, outcome: Outcome) {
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
        if git.workspace {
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
        if changes.layout || changes.configuration || outcome.primary.is_some() {
            // The shared monitor installs the current storage path as its first additional watch.
            if let Some(watch) = monitor.options().additional_paths.first()
                && self.sentinel != watch.path
            {
                self.sentinel.clone_from(&watch.path);
                self.sentinel_stamp = None;
            }
            let sentinel = stamp(&self.sentinel);
            git.workspace |= self.sentinel_stamp != sentinel
                && fs::read_to_string(&self.sentinel)
                    .map_or(true, |contents| contents.trim() != process_sentinel_token());
            self.sentinel_stamp = sentinel;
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
#[path = "tests.rs"]
mod tests;
