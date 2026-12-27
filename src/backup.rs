//! Point-in-time copies of the data, in the AOF's format. To restore one, start
//! with `--aof` pointing at a copy of it.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::aof::{Checksum, snapshot};
use crate::db::Databases;
use crate::writer::FileWriter;

/// A file that takes its place once it is whole, and is removed if it never is.
struct Temp(PathBuf);

impl Temp {
    fn of(path: &Path) -> Self {
        let mut temp = path.as_os_str().to_owned();
        temp.push(".tmp");
        Self(temp.into())
    }

    fn becomes(self, path: &Path) -> io::Result<()> {
        std::fs::rename(&self.0, path)
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        // Not there any more if it took its place.
        let _ = std::fs::remove_file(&self.0);
    }
}

fn create_private(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let file = options.open(path)?;
    // Tells `sweep` that it is being written, for as long as it is open. Where
    // there are no locks, `sweep` leaves everything alone.
    let _ = file.try_lock();
    Ok(file)
}

/// Removes what backups that were killed have left. Another server may be
/// writing to the same place, so only files that nobody holds are touched.
fn sweep(dir: &Path) {
    let entries = std::fs::read_dir(dir).into_iter().flatten().flatten();

    for entry in entries {
        let name = entry.file_name();
        let whole = name.to_str().and_then(|name| name.strip_suffix(".tmp"));

        if whole.and_then(taken_at).is_some()
            && let Ok(file) = File::open(entry.path())
            && file.try_lock().is_ok()
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Writes a file only its owner can read, replacing `path` in one step.
pub fn write_private(path: &Path, data: &[u8]) -> io::Result<()> {
    let temp = Temp::of(path);
    let mut file = create_private(&temp.0)?;
    file.write_all(data)?;
    file.sync_all()?;
    temp.becomes(path)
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
    running: Option<Running>,
    started: u64,
    saved: u64,
    failed: bool,
}

struct Running {
    file: FileWriter<()>,
    /// Of what `file` is given.
    sum: Checksum,
    /// Set by whoever is first: the writer to put it in its place, or `cancel`.
    decided: Arc<AtomicBool>,
}

/// `backup-<ms>.aof` only, so pruning never touches other files.
fn taken_at(name: &str) -> Option<u64> {
    name.strip_prefix("backup-")?
        .strip_suffix(".aof")?
        .parse()
        .ok()
}

fn prune(dir: &Path, keep: usize) -> io::Result<()> {
    if keep == 0 {
        return Ok(());
    }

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

    /// Where a backup taken at `now` goes, noting that it is started.
    fn target(&mut self, now: u64) -> io::Result<(PathBuf, PathBuf)> {
        let Some(dir) = self.dir.clone() else {
            return Err(io::Error::other("no --backup-dir is configured"));
        };

        if self.is_running() {
            return Err(io::Error::other("Background save already in progress"));
        }

        // Never the name of the one before, which may still be cleaning up.
        self.started = now.max(self.started + 1);
        let path = dir.join(format!("backup-{}.aof", self.started));
        Ok((dir, path))
    }

    /// Copies `dbs` as they are now, returning once it is on disk.
    pub fn save(&mut self, dbs: &Databases, now: u64) -> io::Result<()> {
        let (dir, path) = self.target(now)?;
        let outcome = std::fs::create_dir_all(&dir)
            .map(|()| sweep(&dir))
            .and_then(|()| {
                let mut data = snapshot(dbs, now);
                let mut sum = Checksum::default();
                sum.cover(&mut data);
                sum.seal(&mut data);
                write_private(&path, &data)
            })
            .and_then(|()| prune(&dir, self.keep));
        self.finish(outcome.as_ref().err());
        outcome
    }

    /// Starts a backup, to be given data by `write`.
    pub fn begin(&mut self, now: u64) -> io::Result<()> {
        let (dir, path) = self.target(now)?;
        let (keep, temp) = (self.keep, Temp::of(&path));
        let (parent, made) = (dir.clone(), temp.0.clone());
        let decided = Arc::new(AtomicBool::new(false));
        let cancelled = decided.clone();
        let open = move || {
            std::fs::create_dir_all(&parent)?;
            sweep(&parent);
            create_private(&made)
        };
        let finish = move |_| {
            if cancelled.swap(true, Ordering::AcqRel) {
                return Err(io::Error::other("cancelled"));
            }

            temp.becomes(&path)?;
            prune(&dir, keep)
        };
        let file = FileWriter::start(open, finish);
        self.running = Some(Running {
            file,
            sum: Checksum::default(),
            decided,
        });
        Ok(())
    }

    /// Gives up the backup being written. `false` if there is none, or if it is
    /// whole already.
    pub fn cancel(&mut self) -> bool {
        let undecided = |r: &Running| !r.decided.swap(true, Ordering::AcqRel);

        if !self.running.as_ref().is_some_and(undecided) {
            return false;
        }

        // Without its writer, what is written so far is removed.
        self.running = None;
        true
    }

    /// Adds encoded commands to the backup.
    pub fn write(&mut self, mut commands: Vec<u8>) {
        if let Some(running) = &mut self.running {
            running.sum.cover(&mut commands);
            running.file.write(commands);
        }
    }

    /// Says that the backup has everything.
    pub fn end(&mut self) {
        if let Some(running) = &mut self.running {
            let mut last = Vec::new();
            running.sum.seal(&mut last);
            running.file.write(last);
            running.file.end();
        }
    }

    /// Bytes given to `write` that are not written yet.
    pub fn waiting(&self) -> usize {
        self.running.as_ref().map_or(0, |r| r.file.waiting())
    }

    fn finish(&mut self, error: Option<&io::Error>) {
        self.failed = error.is_some();

        match error {
            Some(e) => eprintln!("mq-kv: backup failed: {e}"),
            None => self.saved = self.started,
        }
    }

    /// Collects a finished backup. Whether another is due.
    pub fn tick(&mut self, now: u64) -> bool {
        if let Some(running) = &self.running {
            let Some(outcome) = running.file.poll() else {
                return false;
            };

            self.running = None;
            self.finish(outcome.err().as_ref());
        }

        self.every > 0 && now.saturating_sub(self.started) >= self.every * 1000
    }
}
