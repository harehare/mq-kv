//! Append-only file: every change as a RESP command, replayed at startup.

mod rewrite;

pub(crate) use rewrite::{Sink, write_value};

use crate::position::{HistoryId, LogPos, Offset, Term};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub use rewrite::{snapshot, write_entry};

use crate::command::table::{self, Command, TransactionCmd};
use crate::command::{self, Log, Logged};
use crate::db::Databases;
use crate::resp::{self, Reply};
use crate::writer::FileWriter;

/// When appended commands reach the disk.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Fsync {
    /// Before replying.
    Always,
    /// About once a second, on another thread.
    #[default]
    EverySec,
    /// Left to the OS.
    No,
}

impl Fsync {
    /// The name used by `CONFIG`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::EverySec => "everysec",
            Self::No => "no",
        }
    }
}

impl std::str::FromStr for Fsync {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "always" => Ok(Self::Always),
            "everysec" => Ok(Self::EverySec),
            "no" => Ok(Self::No),
            _ => Err(format!("unknown fsync policy '{s}'")),
        }
    }
}

/// When to rewrite without being asked.
#[derive(Debug, Clone, Copy)]
pub struct AutoRewrite {
    /// Size in bytes below which the file is not rewritten.
    pub min_size: u64,
    /// Growth over the size after the last rewrite. 0 turns it off.
    pub percentage: u64,
}

impl Default for AutoRewrite {
    fn default() -> Self {
        Self {
            min_size: 64 * 1024 * 1024,
            percentage: 100,
        }
    }
}

/// Wait after a failed rewrite before trying again unasked.
const RETRY_AFTER: Duration = Duration::from_secs(60);

/// How far the data goes.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Position {
    /// The term it was written in.
    pub term: Term,
    /// The offset within the primary's stream.
    pub offset: Offset,
    /// Which stream that is. 0 if this is not exact: the data may have more.
    pub history: HistoryId,
    /// The size of the file that holds just this much.
    pub size: u64,
}

struct Rewriting {
    file: FileWriter<File>,
    /// Commands logged since the data written there was whole. `None` until then:
    /// what changes meanwhile is written with it.
    since: Option<Vec<u8>>,
}

/// The append-only file.
pub struct Aof {
    path: PathBuf,
    position_file: Option<File>,
    /// Shared with the syncing thread, which must follow a rewrite.
    file: Arc<Mutex<Arc<File>>>,
    /// Held for as long as the AOF is open; the AOF itself gets replaced.
    _lock: File,
    policy: Fsync,
    /// When to rewrite without being asked.
    pub auto: AutoRewrite,
    pending: Vec<u8>,
    size: u64,
    base_size: u64,
    rewriting: Option<Rewriting>,
    failed_at: Option<Instant>,
    dirty: Arc<AtomicBool>,
    syncing: bool,
    failed: Arc<AtomicBool>,
    /// Bytes written since opening; unlike `size`, a rewrite does not reset it.
    written: Arc<AtomicU64>,
    /// How much of `written` is known to be on disk.
    synced: Arc<AtomicU64>,
}

fn options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

/// Makes a creation or rename in `path`'s directory durable.
fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        File::open(dir)?.sync_all()?;
    }

    Ok(())
}

fn corrupt(what: &str, offset: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("corrupt AOF at byte {offset}: {what}"),
    )
}

fn apply(dbs: &mut Databases, logged: &Logged, offset: usize) -> io::Result<()> {
    let mut log = Log::default();

    match command::replay(dbs, &mut log, logged) {
        Reply::Error(e) => Err(corrupt(&e, offset)),
        _ => Ok(()),
    }
}

/// A transaction read so far, waiting for its `EXEC`.
struct Open {
    start: usize,
    commands: Vec<(usize, Logged)>,
}

/// Applies `data` to `dbs`, returning the length of its whole commands and
/// transactions.
fn replay(dbs: &mut Databases, data: &[u8]) -> io::Result<usize> {
    let mut used = 0;
    let mut open: Option<Open> = None;

    while used < data.len() {
        if data[used] != b'*' {
            return Err(corrupt("expected a command", used));
        }

        let (args, n) = match resp::parse(&data[used..]) {
            Ok(Some((args, n))) if !args.is_empty() => (args, n),
            Ok(Some(_)) => return Err(corrupt("empty command", used)),
            // Cut short by a crash mid-write.
            Ok(None) => break,
            Err(resp::ProtocolError(e)) => return Err(corrupt(e, used)),
        };

        let logged = Logged::parse(args).map_err(|e| corrupt(e, used))?;

        match table::lookup(&logged.args[0]).map(|spec| spec.command) {
            Some(Command::Transaction(TransactionCmd::Multi)) => {
                if open.is_some() {
                    return Err(corrupt("nested MULTI", used));
                }

                open = Some(Open {
                    start: used,
                    commands: Vec::new(),
                });
            }
            Some(Command::Transaction(TransactionCmd::Exec)) => {
                let Some(transaction) = open.take() else {
                    return Err(corrupt("EXEC without MULTI", used));
                };

                for (offset, command) in &transaction.commands {
                    apply(dbs, command, *offset)?;
                }
            }
            _ => match &mut open {
                Some(transaction) => transaction.commands.push((used, logged)),
                None => apply(dbs, &logged, used)?,
            },
        }

        used += n;
    }

    // An unfinished transaction is dropped as a whole.
    Ok(open.map_or(used, |transaction| transaction.start))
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

        // Left by a rewrite that never finished.
        match std::fs::remove_file(sibling(&path, ".rewrite")) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }

        let mut data = Vec::new();
        file.read_to_end(&mut data)?;
        let good = replay(dbs, &data)?;

        if good < data.len() {
            eprintln!(
                "mq-kv: dropping {} bytes of an unfinished command",
                data.len() - good
            );
            file.set_len(good as u64)?;
            file.sync_all()?;
        }

        file.seek(io::SeekFrom::Start(good as u64))?;
        sync_dir(&path)?;

        let mut aof = Self {
            path,
            position_file: None,
            file: Arc::new(Mutex::new(Arc::new(file))),
            _lock: lock,
            policy,
            auto: AutoRewrite::default(),
            pending: Vec::new(),
            size: good as u64,
            base_size: good as u64,
            rewriting: None,
            failed_at: None,
            dirty: Arc::default(),
            syncing: false,
            failed: Arc::default(),
            written: Arc::default(),
            synced: Arc::default(),
        };
        aof.set_policy(policy);
        Ok(aof)
    }

    fn current(&self) -> Arc<File> {
        self.file.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// What `save_position` last wrote.
    pub fn saved_position(&self) -> Option<Position> {
        let text = std::fs::read_to_string(sibling(&self.path, ".position")).ok()?;
        let mut numbers = text.split_whitespace().map(|n| n.parse().ok());
        let term = Term::new(numbers.next()??);
        let offset = Offset::new(numbers.next()??);
        let mut more = || numbers.next().flatten().unwrap_or(0);
        Some(Position {
            term,
            offset,
            history: HistoryId::new(more()),
            size: more(),
        })
    }

    /// Keeps how far the data goes. To be called
    /// once the commands up to it are written, so that it never says more than
    /// the file holds. Synced only under `always`: otherwise a power cut may
    /// leave it ahead of the file.
    pub fn save_position(&mut self, position: Position) -> io::Result<()> {
        let file = match &mut self.position_file {
            Some(file) => file,
            none => none.insert(options().open(sibling(&self.path, ".position"))?),
        };
        file.seek(io::SeekFrom::Start(0))?;
        // Of one length, so that it is written over whole.
        let Position {
            term,
            offset,
            history,
            size,
        } = position;
        let line = format!("{term:020} {offset:020} {history:020} {size:020}\n");
        file.write_all(line.as_bytes())?;

        if self.policy == Fsync::Always {
            file.sync_data()?;
        }

        Ok(())
    }

    /// What `save_vote` last wrote.
    pub fn saved_vote(&self) -> Option<(Term, Option<String>)> {
        let text = std::fs::read_to_string(sibling(&self.path, ".vote")).ok()?;
        let (term, voted) = text.trim_end_matches('\n').split_once(' ')?;
        let voted = (!voted.is_empty()).then(|| voted.to_string());
        Some((term.parse().ok()?, voted))
    }

    /// Keeps the newest term heard of and the vote in it, synced whatever the
    /// policy, as they are rarely written.
    pub fn save_vote(&mut self, term: Term, voted: Option<&str>) -> io::Result<()> {
        let temp = sibling(&self.path, ".vote.new");
        let mut file = options().truncate(true).open(&temp)?;
        file.write_all(format!("{term} {}\n", voted.unwrap_or_default()).as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temp, sibling(&self.path, ".vote"))?;
        sync_dir(&self.path)
    }

    /// The fsync policy in use.
    pub fn policy(&self) -> Fsync {
        self.policy
    }

    /// Changes the fsync policy.
    pub fn set_policy(&mut self, policy: Fsync) {
        self.policy = policy;

        if policy == Fsync::EverySec && !self.syncing {
            self.syncing = true;
            self.spawn_syncer();
        }
    }

    fn spawn_syncer(&self) {
        let file = Arc::downgrade(&self.file);
        let (dirty, failed) = (self.dirty.clone(), self.failed.clone());
        let (written, synced) = (self.written.clone(), self.synced.clone());
        std::thread::spawn(move || {
            while let Some(shared) = file.upgrade() {
                if dirty.swap(false, Ordering::AcqRel) {
                    let current = shared.lock().unwrap_or_else(|e| e.into_inner()).clone();
                    // Read first: what is written during the sync may miss it.
                    let upto = written.load(Ordering::Acquire);

                    match current.sync_data() {
                        Ok(()) => {
                            synced.fetch_max(upto, Ordering::AcqRel);
                        }
                        Err(e) => {
                            eprintln!("mq-kv: AOF fsync: {e}");
                            failed.store(true, Ordering::Release);
                        }
                    }
                }

                drop(shared);
                std::thread::sleep(Duration::from_secs(1));
            }
        });
    }

    /// Queues a command to be written.
    pub fn append(&mut self, command: &Logged) {
        let start = self.pending.len();
        command.encode(&mut self.pending);

        if let Some(since) = self.rewriting.as_mut().and_then(|r| r.since.as_mut()) {
            since.extend_from_slice(&self.pending[start..]);
        }
    }

    /// Appends commands that are already encoded.
    pub fn append_raw(&mut self, commands: &[u8]) {
        self.pending.extend_from_slice(commands);

        if let Some(since) = self.rewriting.as_mut().and_then(|r| r.since.as_mut()) {
            since.extend_from_slice(commands);
        }
    }

    /// Writes appended commands. An error means durability is lost.
    pub fn commit(&mut self) -> io::Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(io::Error::other("an earlier fsync failed"));
        }

        if self.pending.is_empty() {
            return Ok(());
        }

        let file = self.current();
        (&*file).write_all(&self.pending)?;
        self.size += self.pending.len() as u64;
        let added = self.pending.len() as u64;
        let written = self.written.fetch_add(added, Ordering::AcqRel) + added;
        self.pending.clear();

        match self.policy {
            Fsync::Always => {
                file.sync_data()?;
                self.synced.fetch_max(written, Ordering::AcqRel);
            }
            Fsync::EverySec => self.dirty.store(true, Ordering::Release),
            Fsync::No => {}
        }

        Ok(())
    }

    /// Writes appended commands and waits for the disk to have them.
    pub fn sync(&mut self) -> io::Result<()> {
        self.commit()?;
        self.current().sync_data()
    }

    /// Bytes buffered for the log, which `maxmemory` leaves out.
    pub fn buffered(&self) -> usize {
        self.pending.capacity()
            + self.rewriting.as_ref().map_or(0, |r| {
                r.file.waiting() + r.since.as_ref().map_or(0, Vec::capacity)
            })
    }

    /// Where the next command will end up, counted from opening.
    pub fn position(&self) -> LogPos {
        LogPos::new(self.written.load(Ordering::Acquire) + self.pending.len() as u64)
    }

    /// The position up to which the log is on disk.
    pub fn synced(&self) -> LogPos {
        LogPos::new(self.synced.load(Ordering::Acquire))
    }

    /// Bytes in the file.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Bytes in the file after the last rewrite.
    pub fn base_size(&self) -> u64 {
        self.base_size
    }

    /// Whether a rewrite is in progress.
    pub fn is_rewriting(&self) -> bool {
        self.rewriting.is_some()
    }

    /// Whether the file has grown enough to be rewritten.
    pub fn wants_rewrite(&self) -> bool {
        let AutoRewrite {
            min_size,
            percentage,
        } = self.auto;
        let growth = self.base_size.saturating_mul(percentage) / 100;
        percentage > 0
            && self.rewriting.is_none()
            && self.size >= min_size
            && self.size >= self.base_size.saturating_add(growth)
            && self.failed_at.is_none_or(|t| t.elapsed() >= RETRY_AFTER)
    }

    /// Rewrites the file from `dbs` as it is now, all at once.
    /// The caller has checked that no rewrite is running.
    pub fn start_rewrite(&mut self, dbs: &Databases, now: u64) {
        self.begin_rewrite();
        self.write_rewrite(snapshot(dbs, now));
        self.end_rewrite();
    }

    /// Starts a new file, to be given data by `write_rewrite`.
    /// The caller has checked that no rewrite is running.
    pub fn begin_rewrite(&mut self) {
        let temp = sibling(&self.path, ".rewrite");
        self.rewriting = Some(Rewriting {
            file: FileWriter::start(move || options().truncate(true).open(temp), Ok),
            since: None,
        });
    }

    /// Adds encoded commands to the new file.
    pub fn write_rewrite(&mut self, commands: Vec<u8>) {
        if let Some(rewriting) = &self.rewriting {
            rewriting.file.write(commands);
        }
    }

    /// Says that the new file has all data there is now, with what was appended.
    pub fn end_rewrite(&mut self) {
        if let Some(rewriting) = &mut self.rewriting {
            rewriting.file.end();
            rewriting.since = Some(Vec::new());
        }
    }

    /// Bytes given to `write_rewrite` that are not written yet.
    pub fn rewrite_waiting(&self) -> usize {
        self.rewriting.as_ref().map_or(0, |r| r.file.waiting())
    }

    /// Switches to the new file once it is written. A failure before the
    /// switch keeps the old file; an error here means durability is lost.
    pub fn finish_rewrite(&mut self) -> io::Result<()> {
        let Some(written) = self.rewriting.as_ref().and_then(|r| r.file.poll()) else {
            return Ok(());
        };

        // `since` is the tail of what the old file holds once this is done.
        self.commit()?;
        let since = self.rewriting.take().and_then(|r| r.since);
        let since = since.unwrap_or_default();
        let temp = sibling(&self.path, ".rewrite");
        let switched = written.and_then(|mut file| {
            file.write_all(&since)?;
            file.sync_all()?;
            let size = file.stream_position()?;
            std::fs::rename(&temp, &self.path)?;
            Ok((file, size))
        });

        match switched {
            Ok((file, size)) => {
                sync_dir(&self.path)?;
                // The new file was synced whole.
                let written = self.written.load(Ordering::Acquire);
                self.synced.fetch_max(written, Ordering::AcqRel);
                *self.file.lock().unwrap_or_else(|e| e.into_inner()) = Arc::new(file);
                self.size = size;
                self.base_size = size;
                self.failed_at = None;
            }
            Err(e) => {
                eprintln!("mq-kv: AOF rewrite failed: {e}");
                let _ = std::fs::remove_file(temp);
                self.failed_at = Some(Instant::now());
            }
        }

        Ok(())
    }
}
