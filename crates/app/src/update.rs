//! "Check for updates": the app's side of `pavi_update` (ADR 0037).
//!
//! Nothing runs until the user asks. A check and an install each run on their
//! own thread and answer once over a channel the frame loop polls.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, TryRecvError},
    },
    thread,
    time::Duration,
};

use pavi_update::{Program, Version};

/// How soon work in progress is looked at again.
const UPDATE_POLL: Duration = Duration::from_millis(100);

type Check = Receiver<Result<Option<Version>, String>>;
type Install = Receiver<Result<(), String>>;

/// Where the update stands.
#[derive(Default)]
pub(crate) enum UpdateState {
    #[default]
    Idle,
    Checking(Check),
    UpToDate,
    Available(Version),
    Installing {
        version: Version,
        done: Install,
        progress: Arc<DownloadProgress>,
    },
    Installed(Version),
    Failed(String),
}

/// What the install thread has downloaded, and the request to stop it.
#[derive(Default)]
pub(crate) struct DownloadProgress {
    bytes: AtomicU64,
    /// Zero until the server says.
    total: AtomicU64,
    cancelled: AtomicBool,
}

impl DownloadProgress {
    /// The share downloaded, 0 to 1; `None` while the size is unknown.
    pub(crate) fn share(&self) -> Option<f32> {
        let total = self.total.load(Ordering::Relaxed);
        (total > 0)
            .then(|| crate::cast::narrow(self.bytes.load(Ordering::Relaxed) as f64 / total as f64))
    }

    pub(crate) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }
}

/// The update dialog and the work behind it.
#[derive(Default)]
pub(crate) struct Updates {
    pub(crate) open: bool,
    pub(crate) state: UpdateState,
}

impl Updates {
    /// Opens the dialog and asks GitHub, unless there is already something to show.
    pub(crate) fn check(&mut self) {
        self.open = true;
        if matches!(
            self.state,
            UpdateState::Checking(_) | UpdateState::Installing { .. } | UpdateState::Installed(_)
        ) {
            return;
        }
        let (sender, receiver) = mpsc::sync_channel(1);
        self.state = match spawn("pavi-update-check", move || {
            let found = pavi_update::check(env!("CARGO_PKG_VERSION"));
            let _ = sender.send(found.map_err(|error| format!("{error:#}")));
        }) {
            Ok(()) => UpdateState::Checking(receiver),
            Err(error) => UpdateState::Failed(error),
        };
    }

    /// Downloads and installs `version`.
    pub(crate) fn install(&mut self, version: Version) {
        let (sender, done) = mpsc::sync_channel(1);
        let progress = Arc::new(DownloadProgress::default());
        let shared = Arc::clone(&progress);
        self.state = match spawn("pavi-update", move || {
            let installed = pavi_update::install(
                Program::App,
                version,
                &mut |downloaded| {
                    shared.bytes.store(downloaded.bytes, Ordering::Relaxed);
                    let total = downloaded.total.unwrap_or(0);
                    shared.total.store(total, Ordering::Relaxed);
                },
                &|| shared.is_cancelled(),
            );
            let answer = match installed {
                Ok(replaced) => {
                    log::info!("updated to {version}: {replaced:?}");
                    Ok(())
                }
                Err(error) => Err(format!("{error:#}")),
            };
            let _ = sender.send(answer);
        }) {
            Ok(()) => UpdateState::Installing {
                version,
                done,
                progress,
            },
            Err(error) => UpdateState::Failed(error),
        };
    }

    /// Picks up an answer. Returns when to look again, while one is awaited.
    pub(crate) fn poll(&mut self) -> Option<Duration> {
        let next = match &self.state {
            UpdateState::Checking(receiver) => match receiver.try_recv() {
                Ok(Ok(Some(version))) => UpdateState::Available(version),
                Ok(Ok(None)) => UpdateState::UpToDate,
                Ok(Err(error)) => UpdateState::Failed(error),
                Err(TryRecvError::Empty) => return Some(UPDATE_POLL),
                Err(TryRecvError::Disconnected) => stopped(),
            },
            UpdateState::Installing {
                version,
                done,
                progress,
            } => match done.try_recv() {
                Ok(Ok(())) => UpdateState::Installed(*version),
                // Cancelling is not a failure: offer it again.
                Ok(Err(_)) if progress.is_cancelled() => UpdateState::Available(*version),
                Ok(Err(error)) => UpdateState::Failed(error),
                Err(TryRecvError::Empty) => return Some(UPDATE_POLL),
                Err(TryRecvError::Disconnected) => stopped(),
            },
            _ => return None,
        };
        if let UpdateState::Failed(error) = &next {
            log::warn!("update: {error}");
        }
        self.state = next;
        None
    }
}

fn stopped() -> UpdateState {
    UpdateState::Failed("the update stopped unexpectedly".to_owned())
}

fn spawn(name: &str, work: impl FnOnce() + Send + 'static) -> Result<(), String> {
    thread::Builder::new()
        .name(name.to_owned())
        .spawn(work)
        .map(drop)
        .map_err(|error| format!("start the update: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn installing(
        progress: &Arc<DownloadProgress>,
    ) -> (mpsc::SyncSender<Result<(), String>>, Updates) {
        let (sender, done) = mpsc::sync_channel(1);
        let updates = Updates {
            open: true,
            state: UpdateState::Installing {
                version: Version::parse("9.0.0").unwrap(),
                done,
                progress: Arc::clone(progress),
            },
        };
        (sender, updates)
    }

    #[test]
    fn a_check_answers_once_it_arrives() {
        let (sender, receiver) = mpsc::sync_channel(1);
        let mut updates = Updates {
            open: true,
            state: UpdateState::Checking(receiver),
        };
        assert!(updates.poll().is_some());
        sender.send(Ok(Version::parse("9.0.0"))).unwrap();
        assert!(updates.poll().is_none());
        assert!(matches!(updates.state, UpdateState::Available(_)));
    }

    #[test]
    fn a_cancelled_install_offers_the_version_again() {
        let progress = Arc::new(DownloadProgress::default());
        let (sender, mut updates) = installing(&progress);
        progress.cancel();
        sender.send(Err("cancelled".to_owned())).unwrap();
        updates.poll();
        assert!(matches!(updates.state, UpdateState::Available(_)));
    }

    #[test]
    fn a_finished_install_is_not_checked_again() {
        let progress = Arc::new(DownloadProgress::default());
        let (sender, mut updates) = installing(&progress);
        sender.send(Ok(())).unwrap();
        updates.poll();
        updates.check();
        assert!(matches!(updates.state, UpdateState::Installed(_)));
    }

    #[test]
    fn a_thread_that_vanished_is_a_failure() {
        let progress = Arc::new(DownloadProgress::default());
        let (sender, mut updates) = installing(&progress);
        drop(sender);
        updates.poll();
        assert!(matches!(updates.state, UpdateState::Failed(_)));
    }
}
