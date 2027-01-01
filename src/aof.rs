//! Append-only file: every change as a RESP command, replayed at startup.

mod beside;
mod check;
mod checksum;
mod disk;
mod policy;
mod replay;
mod rewriting;

pub use crate::rewrite::{snapshot, write_entry};
pub use beside::Position;
pub use check::{Fix, Report, check, fix};
pub use checksum::Checksum;
pub use policy::{AutoRewrite, Fsync};

use std::fs::File;
use std::io::{self, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mio::Waker;

use self::disk::{Disk, options, sibling, sync_dir};
use self::replay::{Commands, replay_from};
use self::rewriting::Rewriting;
use crate::command::Logged;
use crate::db::Databases;
use crate::position::{HistoryId, LogPos, Term};

/// How long what is written may be without a checksum.
const SEAL_AFTER: Duration = Duration::from_secs(1);

/// The data that the log or backup at `path` comes to. Nothing is changed, and a
/// server may be writing to it.
pub fn read(path: &Path) -> io::Result<Databases> {
    let mut dbs = Databases::default();
    let file = File::open(path)?;
    replay_from(&mut dbs, &mut Commands::new(file))?;
    Ok(dbs)
}

/// The append-only file.
pub struct Aof {
    path: PathBuf,
    position_file: Option<File>,
    /// The last position in the log.
    marked: Option<Position>,
    /// Of the position file when it was last synced.
    filed: Option<(Term, HistoryId)>,
    /// The file, and how much of what was written to it is on disk.
    disk: Disk,
    /// Held for as long as the AOF is open; the AOF itself gets replaced.
    _lock: File,
    policy: Fsync,
    /// When to rewrite without being asked.
    pub auto: AutoRewrite,
    pending: Vec<u8>,
    /// How much of `pending` the checksum has taken in: more than none only
    /// after a write that failed.
    covered: usize,
    /// Set while the file cannot be written.
    stalled: Option<Stalled>,
    /// Of the file, and of the covered part of `pending`.
    sum: Checksum,
    /// Whether something was written that no checksum follows yet.
    bare: bool,
    sealed_at: Instant,
    size: u64,
    base_size: u64,
    rewriting: Option<Rewriting>,
    failed_at: Option<Instant>,
    /// Set until the file is first in place: where to keep a log found there.
    starting: Option<PathBuf>,
}

/// How often a file that could not be written is tried again.
const WRITE_AGAIN_AFTER: Duration = Duration::from_secs(1);

/// Why the file cannot be written.
struct Stalled {
    error: String,
    /// When it was last tried; `None` to try at once.
    tried: Option<Instant>,
}

impl Aof {
    /// Loads `path` into `dbs`, drops a truncated tail and opens it for appending.
    pub fn open(path: &Path, policy: Fsync, dbs: &mut Databases) -> io::Result<Self> {
        let lock = options().open(sibling(path, ".lock"))?;
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("cannot lock AOF: {e}")))?;
        let mut file = options().open(path)?;
        // A rewrite renames over the file, not over a link to it.
        let path = path.canonicalize()?;

        // Left by a rewrite or a start that never finished.
        for left in [".rewrite", ".starting"] {
            match std::fs::remove_file(sibling(&path, left)) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }

        let mut commands = Commands::new(&file);
        let (good, sum) = replay_from(dbs, &mut commands).map_err(|e| {
            let help = "Look at it with --check-aof FILE, which can also mend it";
            io::Error::new(e.kind(), format!("{e}. {help}"))
        })?;
        let marked = commands.position;
        let length = file.metadata()?.len();

        if good < length {
            eprintln!(
                "mq-kv: dropping {} bytes of an unfinished command",
                length - good
            );
            file.set_len(good)?;
            file.sync_all()?;
        }

        file.seek(io::SeekFrom::Start(good))?;
        sync_dir(&path)?;

        Ok(Self {
            marked,
            sum,
            size: good,
            base_size: good,
            ..Self::over(path, file, lock, policy)
        })
    }

    /// A log that is to be at `path` once the data there is now has been copied
    /// to it, as a rewrite does. Until then what is appended goes to a scratch
    /// file, and `path` is left as it is: a log found there is not of this data,
    /// and is then kept beside it.
    pub fn start(path: &Path, policy: Fsync, now: u64) -> io::Result<Self> {
        let lock = options().open(sibling(path, ".lock"))?;
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("cannot lock AOF: {e}")))?;
        // A rewrite renames over the file, not over a link to it.
        // It may not be there yet, and its directory is synced by name.
        let path = match path.canonicalize() {
            Ok(path) => path,
            Err(_) => std::path::absolute(path)?,
        };
        let file = options().truncate(true).open(sibling(&path, ".starting"))?;
        let before = sibling(&path, &format!(".before-{now}"));
        let mut aof = Self::over(path, file, lock, policy);
        aof.starting = Some(before);
        Ok(aof)
    }

    /// Whether the file is still being written for the first time.
    pub fn is_starting(&self) -> bool {
        self.starting.is_some()
    }

    /// Whether writing it for the first time failed, so that there is no log.
    pub fn start_failed(&self) -> bool {
        self.is_starting() && !self.is_rewriting() && self.failed_at.is_some()
    }

    /// Of an empty `file`.
    fn over(path: PathBuf, file: File, lock: File, policy: Fsync) -> Self {
        let mut aof = Self {
            path,
            position_file: None,
            marked: None,
            filed: None,
            disk: Disk::new(file),
            _lock: lock,
            policy,
            auto: AutoRewrite::default(),
            pending: Vec::new(),
            covered: 0,
            stalled: None,
            sum: Checksum::default(),
            bare: false,
            sealed_at: Instant::now(),
            size: 0,
            base_size: 0,
            rewriting: None,
            failed_at: None,
            starting: None,
        };
        aof.set_policy(policy);
        aof
    }

    /// The fsync policy in use.
    pub fn policy(&self) -> Fsync {
        self.policy
    }

    /// Changes the fsync policy.
    pub fn set_policy(&mut self, policy: Fsync) {
        self.policy = policy;

        if policy == Fsync::EverySec {
            self.disk.sync_each_second();
        }
    }

    /// Queues a command to be written.
    pub fn append(&mut self, command: &Logged) {
        let start = self.pending.len();
        command.encode(&mut self.pending);
        self.keep_for_rewrite(start);
    }

    /// Appends commands that are already encoded.
    pub fn append_raw(&mut self, commands: &[u8]) {
        let start = self.pending.len();
        self.pending.extend_from_slice(commands);
        self.keep_for_rewrite(start);
    }

    /// Why the file cannot be written, while it cannot. What is pending is kept
    /// and tried again.
    pub fn write_error(&self) -> Option<&str> {
        self.stalled.as_ref().map(|s| s.error.as_str())
    }

    /// Writes appended commands. An error means durability is lost. Unless the
    /// policy is `always`, a write that fails is no error: see `write_error`.
    pub fn commit(&mut self) -> io::Result<()> {
        if self.disk.has_failed() {
            return Err(io::Error::other("an earlier fsync failed"));
        }

        let waiting = self
            .stalled
            .as_ref()
            .is_some_and(|s| s.tried.is_some_and(|t| t.elapsed() < WRITE_AGAIN_AFTER));

        if self.pending.is_empty() || waiting {
            return Ok(());
        }

        if self.covered < self.pending.len() {
            let mut added = self.pending.split_off(self.covered);
            self.sum.cover(&mut added);
            self.bare = self.sum.is_bare();
            self.pending.append(&mut added);
        }
        let added = self.write_out()?;
        self.disk.wrote(added, self.policy)
    }

    /// Covers with a checksum what has been without one for a while. To be called
    /// now and then.
    pub fn seal_in_time(&mut self) -> io::Result<()> {
        if self.bare && self.sealed_at.elapsed() >= SEAL_AFTER {
            return self.seal();
        }

        Ok(())
    }

    /// Nobody waits for a checksum, so it is not counted as written, and it is
    /// synced along with what comes next: else that would have to wait its turn.
    fn seal(&mut self) -> io::Result<()> {
        self.commit()?;

        if self.stalled.is_none() && std::mem::take(&mut self.bare) {
            self.sealed_at = Instant::now();
            self.sum.seal(&mut self.pending);
            self.write_out()?;
        }

        Ok(())
    }

    /// Writes what is pending as it is, and returns how much that was: nothing
    /// if it could not be written and is to be tried again.
    fn write_out(&mut self) -> io::Result<u64> {
        let added = self.pending.len() as u64;
        let file = self.disk.file();

        if let Err(e) = (&*file).write_all(&self.pending) {
            // What got in of it would be damage with more after it.
            file.set_len(self.size)?;
            (&*file).seek(io::SeekFrom::Start(self.size))?;

            if self.policy == Fsync::Always {
                return Err(e);
            }

            if self.stalled.is_none() {
                eprintln!("mq-kv: cannot write the AOF, refusing writes: {e}");
            }

            self.covered = self.pending.len();
            self.stalled = Some(Stalled {
                error: e.to_string(),
                tried: Some(Instant::now()),
            });
            return Ok(0);
        }

        self.size += added;
        self.written_whole();
        Ok(added)
    }

    /// Forgets what is pending, as the file has it now.
    fn written_whole(&mut self) {
        self.pending.clear();
        self.covered = 0;

        if self.stalled.take().is_some() {
            eprintln!("mq-kv: the AOF can be written again");
        }
    }

    /// Writes appended commands and waits for the disk to have them.
    pub fn sync(&mut self) -> io::Result<()> {
        if let Some(stalled) = &mut self.stalled {
            stalled.tried = None;
        }

        self.seal()?;

        if let Some(stalled) = &self.stalled {
            return Err(io::Error::other(stalled.error.clone()));
        }

        self.disk.file().sync_data()
    }

    /// Bytes in the file.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Bytes in the file after the last rewrite.
    pub fn base_size(&self) -> u64 {
        self.base_size
    }

    /// Has `waker` woken after each sync that nobody waited for.
    pub fn set_waker(&self, waker: Arc<Waker>) {
        self.disk.set_waker(waker);
    }

    /// Bytes buffered for the log, which `maxmemory` leaves out.
    pub fn buffered(&self) -> usize {
        self.pending.capacity() + self.rewrite_buffered()
    }

    /// Where the next command will end up, counted from opening.
    pub fn position(&self) -> LogPos {
        LogPos::new(self.disk.written() + self.pending.len() as u64)
    }

    /// The position up to which the log is on disk.
    pub fn synced(&self) -> LogPos {
        // What is in the scratch file of a start is not yet kept.
        if self.is_starting() {
            return LogPos::default();
        }

        self.disk.synced()
    }
}
