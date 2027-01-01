//! What the append-only file is on disk: how it and those beside it are opened,
//! and when what is written to it is synced.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::Thread;
use std::time::{Duration, Instant};

use mio::Waker;

use super::Fsync;
use crate::position::LogPos;

pub(super) fn options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

pub(super) fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

/// Makes a creation or rename in `path`'s directory durable.
#[cfg_attr(not(unix), allow(unused_variables))]
pub(super) fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        File::open(dir)?.sync_all()?;
    }

    Ok(())
}

/// The file as it is on disk, and how far a sync has got with it. Bytes are
/// counted from opening, through every rewrite.
pub(super) struct Disk {
    /// Shared with the syncing thread, which must follow a rewrite.
    file: Arc<Mutex<Arc<File>>>,
    shared: Shared,
    /// Syncs once a second at most, under `everysec`.
    syncer: Option<Thread>,
}

/// What this side and the syncing thread both go by.
#[derive(Clone, Default)]
struct Shared {
    /// Something was written since the thread last looked.
    dirty: Arc<AtomicBool>,
    /// A sync has failed, so what is on disk is unknown.
    failed: Arc<AtomicBool>,
    /// Bytes written since opening, but for some checksums; unlike the size of
    /// the file, a rewrite does not reset it.
    written: Arc<AtomicU64>,
    /// How much of `written` is known to be on disk.
    synced: Arc<AtomicU64>,
    /// Woken after each sync of the thread, for those who wait for one.
    waker: Arc<OnceLock<Arc<Waker>>>,
}

impl Disk {
    pub fn new(file: File) -> Self {
        Self {
            file: Arc::new(Mutex::new(Arc::new(file))),
            shared: Shared::default(),
            syncer: None,
        }
    }

    pub fn file(&self) -> Arc<File> {
        current(&self.file)
    }

    pub fn written(&self) -> u64 {
        self.shared.written.load(Ordering::Acquire)
    }

    pub fn synced(&self) -> LogPos {
        LogPos::new(self.shared.synced.load(Ordering::Acquire))
    }

    pub fn has_failed(&self) -> bool {
        self.shared.failed.load(Ordering::Acquire)
    }

    pub fn set_waker(&self, waker: Arc<Waker>) {
        // There is one event loop for as long as the file is open.
        let _ = self.shared.waker.set(waker);
    }

    /// Counts `added` bytes that went into the file, and sees to their sync as
    /// `policy` says.
    pub fn wrote(&self, added: u64, policy: Fsync) -> io::Result<()> {
        let written = self.shared.written.fetch_add(added, Ordering::AcqRel) + added;

        match policy {
            Fsync::Always => {
                self.file().sync_data()?;
                self.shared.synced.fetch_max(written, Ordering::AcqRel);
            }
            Fsync::EverySec => {
                if !self.shared.dirty.swap(true, Ordering::AcqRel)
                    && let Some(syncer) = &self.syncer
                {
                    syncer.unpark();
                }
            }
            Fsync::No => {}
        }

        Ok(())
    }

    /// Goes on with `file`, which was synced whole and also has the `added`
    /// bytes that had not gone into the one before.
    pub fn switch_to(&mut self, file: File, added: u64) {
        self.shared.written.fetch_add(added, Ordering::AcqRel);
        let written = self.written();
        self.shared.synced.fetch_max(written, Ordering::AcqRel);
        *self.file.lock().unwrap_or_else(|e| e.into_inner()) = Arc::new(file);
    }

    /// Starts the syncing thread, if it has not been.
    pub fn sync_each_second(&mut self) {
        if self.syncer.is_none() {
            self.syncer = Some(spawn_syncer(&self.file, self.shared.clone()));
        }
    }
}

fn current(file: &Mutex<Arc<File>>) -> Arc<File> {
    file.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

/// Runs until the file it is given is dropped.
fn spawn_syncer(file: &Arc<Mutex<Arc<File>>>, shared: Shared) -> Thread {
    const PERIOD: Duration = Duration::from_secs(1);

    let file = Arc::downgrade(file);
    let syncer = std::thread::spawn(move || {
        while let Some(held) = file.upgrade() {
            if !shared.dirty.swap(false, Ordering::AcqRel) {
                drop(held);
                // The first write after a quiet time ends this, and is synced
                // at once. Else looks now and then whether the file is closed.
                std::thread::park_timeout(PERIOD);
                continue;
            }

            let started = Instant::now();
            let synced_file = current(&held);
            drop(held);
            // Read first: what is written during the sync may miss it.
            let upto = shared.written.load(Ordering::Acquire);

            match synced_file.sync_data() {
                Ok(()) => {
                    shared.synced.fetch_max(upto, Ordering::AcqRel);
                }
                Err(e) => {
                    eprintln!("mq-kv: AOF fsync: {e}");
                    shared.failed.store(true, Ordering::Release);
                }
            }

            if let Some(waker) = shared.waker.get() {
                let _ = waker.wake();
            }

            std::thread::sleep(PERIOD.saturating_sub(started.elapsed()));
        }
    });
    syncer.thread().clone()
}
