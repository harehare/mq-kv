//! Append-only file: every change as a RESP command, replayed at startup.

mod check;
mod checksum;
mod rewrite;

pub(crate) use rewrite::{Sink, write_value};

use crate::position::{HistoryId, LogPos, Offset, Term};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::Thread;
use std::time::{Duration, Instant};

use mio::Waker;

pub use check::{Fix, Report, check, fix};
pub use checksum::Checksum;
pub use rewrite::{snapshot, write_entry};

use crate::command::table::{self, Command, TransactionCmd};
use crate::command::{self, Log, Logged};
use crate::db::{Bytes, Databases};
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

/// Stands before how far the data went once what is before it was written, like
/// the name of a command.
const POSITION: &[u8] = b"POSITION";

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

impl Position {
    /// As it stands in the log itself, where its own place says how much holds it.
    fn encode(&self, out: &mut Vec<u8>) {
        let numbers = [self.term.get(), self.offset.get(), self.history.get()];
        let mut args = vec![POSITION.to_vec()];
        args.extend(numbers.map(|n| n.to_string().into_bytes()));
        crate::resp::encode_command(&args, out);
    }

    fn parse(args: &[Bytes]) -> Option<Self> {
        let [term, offset, history] = args else {
            return None;
        };
        let text = |arg: &Bytes| std::str::from_utf8(arg).ok()?.parse().ok();
        Some(Self {
            term: Term::new(text(term)?),
            offset: Offset::new(text(offset)?),
            history: HistoryId::new(text(history)?),
            size: 0,
        })
    }
}

struct Rewriting {
    file: FileWriter<File>,
    /// Of what `file` is given.
    sum: Checksum,
    /// Commands logged since the data written there was whole. `None` until then:
    /// what changes meanwhile is written with it.
    since: Option<Vec<u8>>,
}

/// The append-only file.
pub struct Aof {
    path: PathBuf,
    position_file: Option<File>,
    /// The last position in the log.
    marked: Option<Position>,
    /// Of the position file when it was last synced.
    filed: Option<(Term, HistoryId)>,
    /// Shared with the syncing thread, which must follow a rewrite.
    file: Arc<Mutex<Arc<File>>>,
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
    dirty: Arc<AtomicBool>,
    /// Syncs once a second at most, under `everysec`.
    syncer: Option<Thread>,
    /// Woken after each such sync, for those who wait for one.
    waker: Arc<OnceLock<Arc<Waker>>>,
    failed: Arc<AtomicBool>,
    /// Bytes written since opening, but for some checksums; unlike `size`, a
    /// rewrite does not reset it.
    written: Arc<AtomicU64>,
    /// How much of `written` is known to be on disk.
    synced: Arc<AtomicU64>,
}

/// How often a file that could not be written is tried again.
const WRITE_AGAIN_AFTER: Duration = Duration::from_secs(1);

/// Why the file cannot be written.
struct Stalled {
    error: String,
    /// When it was last tried; `None` to try at once.
    tried: Option<Instant>,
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

/// What is wrong with a log, as the cause of an `io::Error`.
#[derive(Debug)]
struct Damage {
    /// Where in the log.
    at: u64,
    what: String,
    /// How much of the log can be used without it.
    cut: u64,
}

impl fmt::Display for Damage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "corrupt AOF at byte {}: {}", self.at, self.what)
    }
}

impl std::error::Error for Damage {}

fn corrupt(what: &str, at: u64) -> io::Error {
    let what = what.to_string();
    io::Error::new(io::ErrorKind::InvalidData, Damage { at, what, cut: at })
}

fn apply(dbs: &mut Databases, logged: &Logged, offset: u64) -> io::Result<()> {
    let mut log = Log::default();

    match command::replay(dbs, &mut log, logged) {
        Reply::Error(e) => Err(corrupt(&e, offset)),
        _ => Ok(()),
    }
}

/// A transaction read so far, waiting for its `EXEC`.
struct Open {
    start: u64,
    /// The checksum up to there.
    sum: Checksum,
    commands: Vec<(u64, Logged)>,
}

/// How long what is written may be without a checksum.
const SEAL_AFTER: Duration = Duration::from_secs(1);

/// How much of a log is read at a time.
const CHUNK: usize = 1024 * 1024;

/// Commands read from a log a part at a time, as all of it may be far larger
/// than the data it comes to.
struct Commands<'a, R> {
    file: R,
    /// Read and not parsed yet, from `used` on.
    buffer: Vec<u8>,
    used: usize,
    /// Where in the log `buffer` starts.
    start: u64,
    /// Of the log up to `summed` in `buffer`.
    sum: Checksum,
    summed: usize,
    /// Where in `buffer` the last command starts.
    last: usize,
    /// Where in the log the last checksum ends.
    checked: u64,
    /// Goes on after a checksum that is wrong.
    lenient: bool,
    /// Gets each command, without the checksums.
    copy: Option<&'a mut dyn Write>,
    /// How many were read, without the checksums.
    read: u64,
    /// The last position read, which is not counted either.
    position: Option<Position>,
}

impl<'a, R: Read> Commands<'a, R> {
    fn new(file: R) -> Self {
        Self {
            file,
            buffer: Vec::new(),
            used: 0,
            start: 0,
            sum: Checksum::default(),
            summed: 0,
            last: 0,
            checked: 0,
            lenient: false,
            copy: None,
            read: 0,
            position: None,
        }
    }

    /// The checksum of the log up to `end` in `buffer`.
    fn sum_up_to(&mut self, end: usize) -> &mut Checksum {
        self.sum.add(&self.buffer[self.summed..end]);
        self.summed = end;
        &mut self.sum
    }

    /// Where the next command starts.
    fn offset(&self) -> u64 {
        self.start + self.used as u64
    }

    /// Where the last one that `next` returned starts.
    fn last_offset(&self) -> u64 {
        self.start + self.last as u64
    }

    /// The next whole command, or `None` at the end or where one is cut short.
    fn next(&mut self) -> io::Result<Option<Logged>> {
        loop {
            let rest = &self.buffer[self.used..];

            if rest.first().is_some_and(|&first| first != b'*') {
                return self.cut_short_by_zeros("expected a command");
            }

            match resp::parse(rest) {
                Ok(Some((args, length))) => {
                    let logged = Logged::parse(args).map_err(|e| corrupt(e, self.offset()))?;
                    self.last = self.used;
                    self.used += length;

                    if let [name, told] = logged.args.as_slice()
                        && name == checksum::NAME
                    {
                        self.check(told)?;
                        continue;
                    }

                    if logged.args[0] == POSITION {
                        let position = Position::parse(&logged.args[1..])
                            .ok_or_else(|| corrupt("bad position", self.last_offset()))?;
                        self.position = Some(position);
                        continue;
                    }

                    self.read += 1;

                    if let Some(copy) = &mut self.copy {
                        copy.write_all(&self.buffer[self.last..self.used])?;
                    }

                    return Ok(Some(logged));
                }
                Err(resp::ProtocolError(e)) => return self.cut_short_by_zeros(e),
                Ok(None) => {}
            }

            if !self.fill()? {
                return Ok(None);
            }
        }
    }

    /// `None`, as at the end, if what cannot be read is where writing stopped
    /// and nothing but zeros follows: a power cut may leave the length of a file
    /// and not what was written. Else refuses the log as `what`.
    fn cut_short_by_zeros(&mut self, what: &str) -> io::Result<Option<Logged>> {
        let rest = &self.buffer[self.used..];
        let written = rest
            .iter()
            .rposition(|&b| b != 0)
            .map_or(0, |last| last + 1);
        let unfinished = written < rest.len()
            && match &rest[..written] {
                [] => true,
                begun @ [b'*', ..] => matches!(resp::parse(begun), Ok(None)),
                _ => false,
            };

        if unfinished && self.only_zeros_left()? {
            return Ok(None);
        }

        Err(corrupt(what, self.offset()))
    }

    /// Whether all that is not in `buffer` yet is zeros. Reads it up.
    fn only_zeros_left(&mut self) -> io::Result<bool> {
        let mut part = vec![0; CHUNK];

        loop {
            match self.file.read(&mut part) {
                Ok(0) => return Ok(true),
                Ok(n) if part[..n].iter().all(|&b| b == 0) => {}
                Ok(_) => return Ok(false),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }

    /// Compares the log so far with the checksum just read.
    fn check(&mut self, told: &[u8]) -> io::Result<()> {
        if !self.sum_up_to(self.last).is(told) {
            // What comes next is right if it goes on from what was written.
            if self.lenient && self.sum.go_on_from(told) {
                self.sum_up_to(self.used).was_sealed();
                return Ok(());
            }

            return Err(corrupt(
                "what follows it up to the next checksum was changed",
                self.checked,
            ));
        }

        self.sum_up_to(self.used).was_sealed();
        self.checked = self.offset();
        Ok(())
    }

    /// Whether whole commands come after one that seems to be cut short. A crash
    /// leaves nothing after it, so then its length is wrong. To be asked at the
    /// end of the log.
    fn goes_on(&self) -> bool {
        let rest = &self.buffer[self.used..];

        memchr::memmem::find_iter(rest, b"\r\n*").any(|at| {
            let Ok(Some((args, _))) = resp::parse(&rest[at + 2..]) else {
                return false;
            };
            let Ok(logged) = Logged::parse(args) else {
                return false;
            };
            let Some(spec) = table::lookup(&logged.args[0]) else {
                return logged.args[0] == checksum::NAME || logged.args[0] == POSITION;
            };
            // Those in a payload of `RESTORE`, which may be what is cut short,
            // name an empty key.
            let mut keys = spec.keys(&logged.args).peekable();
            spec.accepts(logged.args.len())
                && keys.peek().is_some()
                && keys.all(|key| !key.is_empty())
        })
    }

    /// Reads more, unless nothing is left.
    fn fill(&mut self) -> io::Result<bool> {
        self.sum_up_to(self.used);
        self.buffer.drain(..self.used);
        self.summed = 0;
        self.last = 0;
        self.start += self.used as u64;
        self.used = 0;

        // What one large command needs is given back.
        if self.buffer.len() < CHUNK {
            self.buffer.shrink_to(2 * CHUNK);
        }

        // Twice what there is: it is parsed anew each time.
        let more = self.buffer.len().max(CHUNK) as u64;
        let mut part = (&mut self.file).take(more);
        Ok(part.read_to_end(&mut self.buffer)? > 0)
    }
}

/// Applies all of `log` to `dbs`, as `replay_from` does.
#[cfg(test)]
fn replay(dbs: &mut Databases, log: impl Read) -> io::Result<(u64, Checksum)> {
    replay_from(dbs, &mut Commands::new(log))
}

/// Applies what `commands` reads to `dbs`, returning the length of its whole
/// commands and transactions, and the checksum of that much.
fn replay_from<R: Read>(
    dbs: &mut Databases,
    commands: &mut Commands<R>,
) -> io::Result<(u64, Checksum)> {
    let mut open: Option<Open> = None;

    replay_with(dbs, commands, &mut open).map_err(|mut e| {
        // Without its end, a transaction goes as a whole.
        if let Some(transaction) = open
            && let Some(damage) = e.get_mut().and_then(|e| e.downcast_mut::<Damage>())
        {
            damage.cut = transaction.start;
        }

        e
    })
}

fn replay_with<R: Read>(
    dbs: &mut Databases,
    commands: &mut Commands<R>,
    open: &mut Option<Open>,
) -> io::Result<(u64, Checksum)> {
    loop {
        let next = commands.next()?;

        // At the end, or cut short by a crash mid-write.
        let Some(logged) = next else {
            let offset = commands.offset();

            if commands.goes_on() {
                return Err(corrupt(
                    "a command is cut short, yet others follow it",
                    offset,
                ));
            }

            // An unfinished transaction is dropped as a whole.
            return Ok(match open.take() {
                Some(transaction) => (transaction.start, transaction.sum),
                None => (offset, commands.sum_up_to(commands.used).clone()),
            });
        };
        let offset = commands.last_offset();

        match table::lookup(&logged.args[0]).map(|spec| spec.command) {
            Some(Command::Transaction(TransactionCmd::Multi)) => {
                if open.is_some() {
                    return Err(corrupt("nested MULTI", offset));
                }

                *open = Some(Open {
                    start: offset,
                    sum: commands.sum_up_to(commands.last).clone(),
                    commands: Vec::new(),
                });
            }
            Some(Command::Transaction(TransactionCmd::Exec)) => {
                let Some(transaction) = open else {
                    return Err(corrupt("EXEC without MULTI", offset));
                };

                for (offset, command) in &transaction.commands {
                    apply(dbs, command, *offset)?;
                }

                *open = None;
            }
            // Perhaps what was its end, and all after it would go with it.
            None if open.is_some() => {
                return Err(corrupt("unknown command in a transaction", offset));
            }
            _ => match open {
                Some(transaction) => transaction.commands.push((offset, logged)),
                None => apply(dbs, &logged, offset)?,
            },
        }
    }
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

        let mut aof = Self {
            path,
            position_file: None,
            marked,
            filed: None,
            file: Arc::new(Mutex::new(Arc::new(file))),
            _lock: lock,
            policy,
            auto: AutoRewrite::default(),
            pending: Vec::new(),
            covered: 0,
            stalled: None,
            sum,
            bare: false,
            sealed_at: Instant::now(),
            size: good,
            base_size: good,
            rewriting: None,
            failed_at: None,
            dirty: Arc::default(),
            syncer: None,
            waker: Arc::default(),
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

    /// The position that the log itself ends with, as far as it has any.
    pub fn logged_position(&self) -> Option<Position> {
        self.marked
    }

    /// Puts `position` after the commands about to be written, so that under
    /// `always` the one sync makes both last. Without replicas nothing is counted,
    /// which is said once if something was before.
    pub fn mark(&mut self, position: Position) {
        // What is pending may be tried for long: it is not to grow with each try.
        if self.stalled.is_some() {
            return;
        }

        let counted = |p: Position| p.offset != Offset::default();
        let due = if counted(position) {
            self.policy == Fsync::Always
        } else {
            self.marked.is_some_and(counted)
        };

        if due && !self.pending.is_empty() {
            position.encode(&mut self.pending);
            self.marked = Some(position);
        }
    }

    /// Keeps how far the data goes beside the log too. To be called
    /// once the commands up to it are written, so that it never says more than
    /// the file holds. Under `always` the log says it for what has commands, so
    /// this is synced only for a term or a history that began without any.
    /// Otherwise a power cut may leave it ahead of the file.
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

        let began = Some((term, history));
        let marked = self.marked.map(|m| (m.term, m.history));

        if self.policy == Fsync::Always && marked != began && self.filed != began {
            file.sync_data()?;
            self.filed = began;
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

        if policy == Fsync::EverySec && self.syncer.is_none() {
            self.syncer = Some(self.spawn_syncer());
        }
    }

    /// Has `waker` woken after each sync that nobody waited for.
    pub fn set_waker(&self, waker: Arc<Waker>) {
        // There is one event loop for as long as the file is open.
        let _ = self.waker.set(waker);
    }

    fn spawn_syncer(&self) -> Thread {
        const PERIOD: Duration = Duration::from_secs(1);

        let file = Arc::downgrade(&self.file);
        let (dirty, failed) = (self.dirty.clone(), self.failed.clone());
        let (written, synced) = (self.written.clone(), self.synced.clone());
        let waker = self.waker.clone();
        let syncer = std::thread::spawn(move || {
            while let Some(shared) = file.upgrade() {
                if !dirty.swap(false, Ordering::AcqRel) {
                    drop(shared);
                    // The first write after a quiet time ends this, and is synced
                    // at once. Else looks now and then whether the file is closed.
                    std::thread::park_timeout(PERIOD);
                    continue;
                }

                let started = Instant::now();
                let current = shared.lock().unwrap_or_else(|e| e.into_inner()).clone();
                drop(shared);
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

                if let Some(waker) = waker.get() {
                    let _ = waker.wake();
                }

                std::thread::sleep(PERIOD.saturating_sub(started.elapsed()));
            }
        });
        syncer.thread().clone()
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

    /// Why the file cannot be written, while it cannot. What is pending is kept
    /// and tried again.
    pub fn write_error(&self) -> Option<&str> {
        self.stalled.as_ref().map(|s| s.error.as_str())
    }

    /// Writes appended commands. An error means durability is lost. Unless the
    /// policy is `always`, a write that fails is no error: see `write_error`.
    pub fn commit(&mut self) -> io::Result<()> {
        if self.failed.load(Ordering::Acquire) {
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
        let written = self.written.fetch_add(added, Ordering::AcqRel) + added;

        match self.policy {
            Fsync::Always => {
                self.current().sync_data()?;
                self.synced.fetch_max(written, Ordering::AcqRel);
            }
            Fsync::EverySec => {
                if !self.dirty.swap(true, Ordering::AcqRel)
                    && let Some(syncer) = &self.syncer
                {
                    syncer.unpark();
                }
            }
            Fsync::No => {}
        }

        Ok(())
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
        let file = self.current();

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

    /// As `start_rewrite`, and waits for the new file to be in place.
    pub fn rewrite_now(&mut self, dbs: &Databases, now: u64) -> io::Result<()> {
        self.start_rewrite(dbs, now);

        while self.is_rewriting() {
            std::thread::sleep(Duration::from_millis(1));
            self.finish_rewrite()?;
        }

        match self.failed_at {
            None => Ok(()),
            Some(_) => Err(io::Error::other("the AOF could not be rewritten")),
        }
    }

    /// Starts a new file, to be given data by `write_rewrite`.
    /// The caller has checked that no rewrite is running.
    pub fn begin_rewrite(&mut self) {
        let temp = sibling(&self.path, ".rewrite");
        self.rewriting = Some(Rewriting {
            file: FileWriter::start(move || options().truncate(true).open(temp), Ok),
            sum: Checksum::default(),
            since: None,
        });
    }

    /// Adds encoded commands to the new file.
    pub fn write_rewrite(&mut self, mut commands: Vec<u8>) {
        if let Some(rewriting) = &mut self.rewriting {
            rewriting.sum.cover(&mut commands);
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
        let Some(Rewriting { mut sum, since, .. }) = self.rewriting.take() else {
            return Ok(());
        };
        let mut since = since.unwrap_or_default();

        // What was rewritten holds only data.
        if let Some(position) = self.marked {
            position.encode(&mut since);
        }

        sum.add(&since);
        sum.seal(&mut since);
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
                // What the old file could not take is part of the new one, and
                // is not to be written after it.
                self.written
                    .fetch_add(self.pending.len() as u64, Ordering::AcqRel);
                self.written_whole();
                // The new file was synced whole.
                let written = self.written.load(Ordering::Acquire);
                self.synced.fetch_max(written, Ordering::AcqRel);
                *self.file.lock().unwrap_or_else(|e| e.into_inner()) = Arc::new(file);
                self.sum = sum;
                self.bare = false;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DbIndex;

    /// A file that gives a few bytes at a time.
    struct Slow<'a>(&'a [u8], usize);

    impl Read for Slow<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let n = buffer.len().min(self.1);
            self.0.read(&mut buffer[..n])
        }
    }

    fn encoded(commands: &[&[&[u8]]]) -> Vec<u8> {
        let mut log = Vec::new();

        for command in commands {
            let args: Vec<_> = command.iter().map(|arg| arg.to_vec()).collect();
            resp::encode_command(&args, &mut log);
        }

        log
    }

    #[test]
    fn a_log_larger_than_what_is_read_at_once() {
        // Around the size of a part, and several times that.
        let values: Vec<Vec<u8>> = [0, 1, CHUNK - 40, CHUNK, 5 * CHUNK, 3]
            .map(|size| vec![b'v'; size])
            .into();
        let mut log = Vec::new();

        for value in &values {
            log.extend(encoded(&[&[b"RPUSH", b"l", value]]));
        }

        for piece in [4099, CHUNK, usize::MAX] {
            let mut dbs = Databases::default();
            assert_eq!(
                replay(&mut dbs, Slow(&log, piece)).unwrap().0,
                log.len() as u64
            );
            let mut commands = Commands::new(Slow(&log, piece));

            for value in &values {
                assert!(&commands.next().unwrap().unwrap().args[2] == value);
            }

            assert!(commands.next().unwrap().is_none());
            assert!(commands.buffer.capacity() <= 2 * CHUNK);
        }
    }

    #[test]
    fn a_log_cut_anywhere_ends_at_the_last_whole_command() {
        let parts = [
            encoded(&[&[b"INCR", b"n"]]),
            encoded(&[&[b"INDB", b"3", b"INCR", b"n"]]),
            encoded(&[&[b"MULTI"], &[b"INCR", b"n"], &[b"INCR", b"n"], &[b"EXEC"]]),
            encoded(&[&[b"INCR", b"n"]]),
        ];
        let log = parts.concat();
        let ends: Vec<usize> = (0..=parts.len())
            .map(|n| parts[..n].concat().len())
            .collect();

        for cut in 0..=log.len() {
            let mut dbs = Databases::default();
            let whole = ends.iter().rposition(|&end| end <= cut).unwrap();
            let (good, _) = replay(&mut dbs, Slow(&log[..cut], 7)).unwrap();
            assert_eq!(good, ends[whole] as u64);
            assert_eq!(dbs[DbIndex::FIRST].dict.len(), usize::from(whole > 0));
        }
    }

    #[test]
    fn a_wrong_length_does_not_take_what_follows_with_it() {
        let set: &[&[u8]] = &[b"SET", b"key", b"value"];
        let whole = encoded(&[set]).len();
        let mut log = encoded(&[set; 5]);
        // The length of the value of the second one.
        let at = whole * 2 - 10;
        assert_eq!(log[at], b'5');
        log.splice(at..=at, *b"5000");
        let error = replay(&mut Databases::default(), &log[..]).unwrap_err();
        let told = format!("corrupt AOF at byte {whole}: a command is cut short");
        assert!(error.to_string().starts_with(&told), "{error}");

        // The same for what was the end of a transaction.
        let lost = encoded(&[&[b"MULTI"], set, &[b"EXFC"], set]);
        let error = replay(&mut Databases::default(), &lost[..]).unwrap_err();
        assert!(error.to_string().contains("unknown command"), "{error}");
    }

    #[test]
    fn a_payload_cut_short_is_not_taken_for_a_wrong_length() {
        let payload = encoded(&[
            &[b"HSET", b"", b"a", b"1"],
            &[b"HPEXPIREAT", b"", b"1900000000000", b"FIELDS", b"1", b"a"],
            &[b"HSET", b"", b"b", b"1"],
        ]);
        let set: &[&[u8]] = &[b"SET", b"key", b"value"];
        let whole = encoded(&[set]).len();
        let log = encoded(&[set, &[b"RESTORE", b"h", b"0", &payload]]);

        for cut in whole..log.len() {
            let (good, _) = replay(&mut Databases::default(), &log[..cut]).unwrap();
            assert_eq!(good, whole as u64, "cut at {cut}");
        }
    }

    #[test]
    fn corruption_is_told_by_its_place_in_the_log() {
        let mut log = encoded(&[&[b"SET", b"k", &vec![b'v'; 2 * CHUNK]]]);
        let place = log.len();
        log.extend(b"nonsense");
        let error = replay(&mut Databases::default(), Slow(&log, 5000)).unwrap_err();
        let wanted = format!("corrupt AOF at byte {place}: expected a command");
        assert_eq!(error.to_string(), wanted);
    }
}
