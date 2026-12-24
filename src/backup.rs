//! Point-in-time copies of the data, in the AOF's format. To restore one, start
//! with `--aof` pointing at a copy of it.

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, TryRecvError};

use crate::aof::snapshot;
use crate::db::Db;

/// Writes a file only its owner can read, replacing `path` in one step.
pub fn write_private(path: &Path, data: &[u8]) -> io::Result<()> {
    let mut temp = path.as_os_str().to_owned();
    temp.push(".tmp");
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&temp)?;
    file.write_all(data)?;
    file.sync_all()?;
    std::fs::rename(temp, path)
}

/// Whether the caller waits for a backup to reach the disk.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SaveMode {
    /// `SAVE`
    Blocking,
    /// `BGSAVE`
    Background,
}

/// Point-in-time copies of the data set.
#[derive(Default)]
pub struct Backups {
    /// Where backups are written; `None` disables them.
    pub dir: Option<PathBuf>,
    /// Seconds between automatic backups; 0 means none.
    pub every: u64,
    /// Older backups are deleted; 0 keeps all.
    pub keep: usize,
    running: Option<Receiver<io::Result<()>>>,
    started: u64,
    saved: u64,
    failed: bool,
}

/// `backup-<ms>.aof` only, so pruning never touches other files.
fn taken_at(name: &str) -> Option<u64> {
    name.strip_prefix("backup-")?
        .strip_suffix(".aof")?
        .parse()
        .ok()
}

fn prune(dir: &Path, keep: usize) -> io::Result<()> {
    let mut found: Vec<(u64, PathBuf)> = std::fs::read_dir(dir)?
        .filter_map(|entry| {
            let entry = entry.ok()?;
            Some((taken_at(entry.file_name().to_str()?)?, entry.path()))
        })
        .collect();
    found.sort_unstable_by(|a, b| b.cmp(a));

    for (_, path) in found.into_iter().skip(keep) {
        std::fs::remove_file(path)?;
    }

    Ok(())
}

impl Backups {
    /// When the last successful backup was taken, in ms.
    pub fn last_saved(&self) -> u64 {
        self.saved
    }

    /// Whether the last backup failed.
    pub fn last_failed(&self) -> bool {
        self.failed
    }

    /// Whether a backup is being written.
    pub fn is_running(&self) -> bool {
        self.running.is_some()
    }

    /// Copies `db` as it is now. With `wait`, returns once it is on disk.
    pub fn start(&mut self, db: &Db, now: u64, mode: SaveMode) -> io::Result<()> {
        let Some(dir) = self.dir.clone() else {
            return Err(io::Error::other("no --backup-dir is configured"));
        };

        if self.is_running() {
            return Err(io::Error::other("Background save already in progress"));
        }

        let data = snapshot(db, now);
        let keep = self.keep;
        let (send, done) = std::sync::mpsc::channel();
        let write = move || {
            std::fs::create_dir_all(&dir)?;
            write_private(&dir.join(format!("backup-{now}.aof")), &data)?;

            if keep > 0 {
                prune(&dir, keep)?;
            }

            Ok(())
        };
        self.started = now;

        if mode == SaveMode::Blocking {
            let outcome: io::Result<()> = write();
            self.finish(outcome.as_ref().err());
            return outcome;
        }

        std::thread::spawn(move || {
            let _ = send.send(write());
        });
        self.running = Some(done);
        Ok(())
    }

    fn finish(&mut self, error: Option<&io::Error>) {
        self.failed = error.is_some();

        match error {
            Some(e) => eprintln!("mq-kv: backup failed: {e}"),
            None => self.saved = self.started,
        }
    }

    /// Collects a finished backup and starts one when due.
    pub fn tick(&mut self, db: &Db, now: u64) {
        if let Some(running) = &self.running {
            let outcome = match running.try_recv() {
                Err(TryRecvError::Empty) => return,
                Err(TryRecvError::Disconnected) => Err(io::Error::other("backup thread died")),
                Ok(outcome) => outcome,
            };

            self.running = None;
            self.finish(outcome.err().as_ref());
        }

        let due = self.every > 0 && now.saturating_sub(self.started) >= self.every * 1000;

        if due && let Err(e) = self.start(db, now, SaveMode::Background) {
            self.started = now;
            eprintln!("mq-kv: backup failed: {e}");
        }
    }
}
