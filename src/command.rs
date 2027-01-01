//! Commands on the data. Writes are reported as deterministic commands, for the
//! AOF and the replicas.

mod bits;
mod connection;
pub mod databases;
pub(crate) mod docs;
mod dump;
mod hash;
mod inspect;
mod keys;
mod list;
mod log;
/// `MD.*`, and the queries among them that run elsewhere.
pub mod markdown;
mod pathhash;
mod recall;
pub mod script;

/// The commands that recreate a memory.
pub(crate) use recall::dump as dump_memory;
mod geo;
mod hll;
mod increx;
mod lcs;
mod set;
pub(crate) mod sort;
mod stream;
mod string;
pub mod table;
mod zset;

use std::collections::HashSet;
use std::hash::Hash;
use std::time::Duration;

use crate::collections::Cell;
use crate::db::{Bytes, Came, Databases, Db, Due, Freeing, Object, Value};
use crate::resp::Reply;
pub use crate::time::{TimeBase, TimeUnit, UnixMillis};
pub use databases::run_in;
pub use docs::catalog;
pub(crate) use keys::CopyArgs;
pub use list::Side;
pub use log::{Log, Logged, Removal};
pub(crate) use log::{claim_command, encode_in, entries_read, start_in};
pub(crate) use stream::{config_command, record_command};
use table::{Blocks, Command, ScriptCmd, Spec};

/// What a command produces.
pub type Result = std::result::Result<Reply, Error>;

/// Why a command failed; each maps to an error reply.
#[derive(Debug)]
pub enum Error {
    /// Wrong number of arguments.
    Arity,
    /// The key holds another type.
    WrongType,
    /// An argument is not an integer.
    NotInteger,
    /// An argument is not a number.
    NotFloat,
    /// The arguments make no sense together.
    Syntax,
    /// Any other error, with its full text.
    Other(&'static str),
    /// One that names something the client gave.
    Named(String),
}

impl Error {
    pub(crate) fn message(&self) -> &str {
        match self {
            Self::Arity => "ERR wrong number of arguments",
            Self::WrongType => "WRONGTYPE Operation against a key holding the wrong kind of value",
            Self::NotInteger => "ERR value is not an integer or out of range",
            Self::NotFloat => "ERR value is not a valid float",
            Self::Syntax => "ERR syntax error",
            Self::Other(message) => message,
            Self::Named(message) => message,
        }
    }
}

/// What a command on the data works with.
pub struct Context<'a> {
    /// The keyspace.
    pub db: &'a mut Db,
    /// Current time in ms; `REPLAY_TIME` while replaying.
    pub now: u64,
    /// Where changes are recorded.
    pub log: &'a mut Log,
}

/// The classes of events that commands note themselves, as the server numbers
/// them.
pub(crate) const GENERIC_EVENT: u16 = 1 << 2;
pub(crate) const EXPIRED_EVENT: u16 = 1 << 8;
pub(crate) const EVICTED_EVENT: u16 = 1 << 9;

/// The time while replaying, so that nothing expires.
const REPLAY_TIME: u64 = 0;

impl<'a> Context<'a> {
    /// A context for commands run at `now`.
    pub fn new(db: &'a mut Db, now: u64, log: &'a mut Log) -> Self {
        Self { db, now, log }
    }

    /// A context for re-running logged commands, which records nothing.
    pub fn replaying(db: &'a mut Db, log: &'a mut Log) -> Self {
        Self::new(db, REPLAY_TIME, log)
    }
    /// Whether this re-runs a log, which must accept whatever was accepted when
    /// it was written.
    pub fn is_replaying(&self) -> bool {
        self.now == REPLAY_TIME
    }

    /// Removes `key` if its time has passed.
    pub fn expire_if_due(&mut self, key: &[u8]) {
        if self.db.is_expired(key, self.now) {
            if self.db.due == Due::Hide {
                self.db.park(key);
                return;
            }

            self.db.expired += 1;
            self.db.remove(key);
            self.log.del(key);
            self.log.removed(EXPIRED_EVENT, "expired", key);
            return;
        }

        // During replay `now` is 0, so fields stay too.
        let due = self.db.expire_fields(key, self.now);

        if !due.is_empty() {
            self.log.hdel(key, due);
            self.log.removed(EXPIRED_EVENT, "hexpired", key);

            if self.db.value(key).is_none() {
                self.log.removed(GENERIC_EVENT, "del", key);
            }
        }
    }

    /// The value of a live key, counting this as a use.
    pub fn value(&mut self, key: &[u8]) -> Option<&mut Value> {
        self.expire_if_due(key);
        let object = self.db.dict.get_mut(key);
        self.db.lookups.note(object.is_some());

        if object.is_none() && self.db.lookups.counting {
            self.db.heard.note(Came::Missed, key);
        }

        let object = object?;

        if !self.db.unseen {
            object.access.touch(self.now, &mut self.db.rng);
        }

        Some(&mut object.value)
    }

    /// The object at a live key, which does not count as a use.
    pub fn look(&mut self, key: &[u8]) -> Option<&Object> {
        self.expire_if_due(key);
        let object = self.db.dict.peek(key);
        self.db.lookups.note(object.is_some());

        if object.is_none() && self.db.lookups.counting {
            self.db.heard.note(Came::Missed, key);
        }

        object
    }

    /// Logs a command as it was received.
    pub fn record(&mut self, args: &[Bytes]) {
        self.log.verbatim(args);
    }

    /// Deletes `key` if it holds an empty collection.
    pub fn remove_if_empty(&mut self, key: &[u8]) {
        if self.db.value(key).is_some_and(Value::is_empty_collection) {
            self.db.remove(key);
        }
    }
}

/// Borrows the value of a collection type, or `None` if the key is missing.
macro_rules! typed {
    ($ctx:expr, $key:expr, $variant:ident) => {
        match $ctx.value($key) {
            None => None,
            Some(crate::db::Value::$variant(v)) => Some(v),
            Some(_) => return Err(crate::command::Error::WrongType),
        }
    };
}

/// Like `typed!`, creating an empty value first.
macro_rules! typed_or_insert {
    ($ctx:expr, $key:expr, $variant:ident) => {{
        if $ctx.value($key).is_none() {
            $ctx.db.set(
                $key,
                crate::db::Value::$variant(Default::default()),
                $ctx.now,
            );
        }

        match $ctx.value($key) {
            Some(crate::db::Value::$variant(v)) => v,
            _ => return Err(crate::command::Error::WrongType),
        }
    }};
}
/// Typed access to a key.
pub(crate) use {typed, typed_or_insert};

thread_local! {
    /// Set while a log is re-run, which must accept whatever was accepted when
    /// it was written: earlier versions took `007` or `+7` for a number.
    static LENIENT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether a log is being re-run.
pub(crate) fn replaying_log() -> bool {
    LENIENT.get()
}

/// Refuses anything but the one optional `ASYNC` or `SYNC` of a flush.
pub(crate) fn check_flush(args: &[Bytes]) -> std::result::Result<Freeing, Error> {
    match args {
        [_] => Ok(Freeing::Later),
        [_, how] if how.eq_ignore_ascii_case(b"ASYNC") => Ok(Freeing::Later),
        [_, how] if how.eq_ignore_ascii_case(b"SYNC") => Ok(Freeing::Now),
        _ if replaying_log() => Ok(Freeing::Later),
        _ => Err(Error::Syntax),
    }
}

/// Parses a whole number, spelled as `intset::integer` takes it.
pub fn parse_int(arg: &[u8]) -> std::result::Result<i64, Error> {
    crate::intset::integer(arg)
        .or_else(|| crate::resp::number(arg).filter(|_| LENIENT.get()))
        .ok_or(Error::NotInteger)
}

/// Parses a number; NaN is refused.
pub fn parse_float(arg: &[u8]) -> std::result::Result<f64, Error> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|f| !f.is_nan())
        .ok_or(Error::NotFloat)
}

/// `current + by`, spelled for storing. Infinities are refused.
pub(crate) fn float_sum(current: f64, by: f64) -> std::result::Result<Bytes, Error> {
    let sum = current + by;

    if !sum.is_finite() {
        return Err(Error::Other("ERR increment would produce NaN or Infinity"));
    }

    // -0 is written as 0.
    let sum = if sum == 0.0 { 0.0 } else { sum };
    Ok(sum.to_string().into_bytes())
}

/// Most items a random pick with repeats may ask for.
const MAX_SAMPLE: u64 = 1 << 20;

/// What the count of a `*RANDMEMBER` asks for.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Pick {
    /// Without a count: one item, replied by itself.
    One,
    /// Up to this many different items.
    Distinct(usize),
    /// This many, any of which may come again.
    Repeating(usize),
}

impl Pick {
    /// A negative count allows repeats.
    pub(crate) fn parse(count: Option<&[u8]>) -> std::result::Result<Self, Error> {
        let Some(count) = count else {
            return Ok(Self::One);
        };
        let count = parse_int(count)?;

        if let Ok(different) = usize::try_from(count) {
            return Ok(Self::Distinct(different));
        }

        usize::try_from(count.unsigned_abs())
            .ok()
            .filter(|&n| n as u64 <= MAX_SAMPLE)
            .map(Self::Repeating)
            .ok_or(Error::Other("ERR value is out of range"))
    }
}

/// Picks from `len` items as `pick` says. `one` draws any item, and `name`
/// tells two apart. Only a pick of a good share of the items reads `all` of
/// them.
pub(crate) fn sample<T: Copy, N: Hash + Eq, I: Iterator<Item = T>>(
    len: usize,
    pick: Pick,
    seed: u64,
    one: impl Fn(u64) -> Option<T>,
    name: impl Fn(T) -> N,
    all: impl FnOnce() -> I,
) -> Vec<T> {
    let mut rng = crate::eviction::Rng::seeded(seed);

    if len == 0 {
        return Vec::new();
    }

    let take = match pick {
        Pick::Repeating(count) => return (0..count).filter_map(|_| one(rng.draw())).collect(),
        Pick::Distinct(count) => count.min(len),
        Pick::One => 1,
    };

    // Few of many: draw, and again for one already drawn.
    if take <= len / 3 {
        let mut seen = HashSet::with_capacity(take);
        let mut picked = Vec::with_capacity(take);

        while picked.len() < take {
            if let Some(item) = one(rng.draw())
                && seen.insert(name(item))
            {
                picked.push(item);
            }
        }

        return picked;
    }

    let mut picked: Vec<T> = all().collect();

    // The first `take` steps of a shuffle.
    for i in 0..take {
        let j = i + (rng.draw() % (picked.len() - i) as u64) as usize;
        picked.swap(i, j);
    }

    picked.truncate(take);
    picked
}

/// What `TTL`, `EXPIRETIME` and their kind reply.
#[derive(Debug, Clone, Copy)]
pub(crate) enum TimeReply {
    /// There is no such key or field.
    Missing,
    /// It never expires.
    Never,
    /// The time left, or when it expires, in ms.
    Millis(u64),
}

impl TimeReply {
    /// In whole `unit`s, to the nearest: -2 and -1 stand for the other cases.
    pub(crate) fn number(self, unit: TimeUnit) -> i64 {
        match self {
            Self::Missing => -2,
            Self::Never => -1,
            Self::Millis(ms) => (ms.saturating_add(unit.millis() / 2) / unit.millis()) as i64,
        }
    }
}

/// The most string bytes one reply may gather from many places. A client that
/// far behind on reading is dropped anyway.
pub(crate) const MAX_REPLY: usize = 256 * 1024 * 1024;

/// Counts a reply as it is built. Commands that can name one value many times
/// check it, so that a short request cannot take all the memory there is.
#[derive(Default)]
pub(crate) struct ReplySize(usize);

impl ReplySize {
    /// Adds `bytes`, refusing once the whole is past `MAX_REPLY`.
    pub(crate) fn add(&mut self, bytes: usize) -> std::result::Result<(), Error> {
        self.0 = self.0.saturating_add(bytes);

        if self.0 > MAX_REPLY {
            return Err(Error::Other("ERR reply is too large"));
        }

        Ok(())
    }

    /// Gathers `items`, making no more of them than fit.
    pub(crate) fn gather(
        &mut self,
        items: impl IntoIterator<Item = Reply>,
    ) -> std::result::Result<Vec<Reply>, Error> {
        items
            .into_iter()
            .map(|item| self.add(item.payload()).map(|()| item))
            .collect()
    }
}

/// An array reply of strings.
pub fn bulks<T: AsRef<[u8]>>(items: impl IntoIterator<Item = T>) -> Reply {
    let bulk = |item: T| Reply::Bulk(item.as_ref().to_vec());
    Reply::Array(items.into_iter().map(bulk).collect())
}

/// `cursor [MATCH pattern] [COUNT n]` over the fields or members of one key.
pub(crate) struct ScanArgs<'a> {
    cursor: u64,
    pattern: Option<&'a [u8]>,
    count: usize,
    /// Whether to leave out what goes with each name.
    pub(crate) names_only: bool,
}

impl<'a> ScanArgs<'a> {
    pub(crate) fn parse(cursor: &[u8], options: &'a [Bytes]) -> std::result::Result<Self, Error> {
        Self::parse_with(cursor, options, None)
    }

    /// The options as far as they matter: without a key to scan, only the cursor
    /// is looked at.
    pub(crate) fn wanted(options: &'a [Bytes], exists: bool) -> &'a [Bytes] {
        if exists { options } else { &[] }
    }

    /// Like `parse`, also taking the word that asks for names only.
    pub(crate) fn parse_with(
        cursor: &[u8],
        options: &'a [Bytes],
        names_only: Option<&[u8]>,
    ) -> std::result::Result<Self, Error> {
        let cursor = std::str::from_utf8(cursor)
            .ok()
            .and_then(|c| c.parse().ok())
            .ok_or(Error::Other("ERR invalid cursor"))?;
        let mut parsed = Self {
            cursor,
            pattern: None,
            count: 10,
            names_only: false,
        };
        let mut options = options.iter();

        while let Some(name) = options.next() {
            if names_only.is_some_and(|word| name.eq_ignore_ascii_case(word)) {
                parsed.names_only = true;
                continue;
            }

            let given = options.next().ok_or(Error::Syntax)?;

            if name.eq_ignore_ascii_case(b"MATCH") {
                parsed.pattern = Some(given);
            } else if name.eq_ignore_ascii_case(b"COUNT") {
                parsed.count = usize::try_from(parse_int(given)?)
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or(Error::Syntax)?;
            } else {
                return Err(Error::Syntax);
            }
        }

        Ok(parsed)
    }

    pub(crate) fn matches(&self, name: &[u8]) -> bool {
        self.pattern.is_none_or(|p| crate::glob::matches(p, name))
    }

    /// The next part of a table: names, and values if `V` holds them. `scan`
    /// is the table's, or visits nothing if there is none.
    pub(crate) fn run<V: Cell>(
        &self,
        scan: impl FnOnce(u64, usize, &mut dyn FnMut(&[u8], &[u8])) -> u64,
    ) -> Reply {
        self.page(|cursor, count, found| {
            scan(cursor, count, &mut |name, value| {
                if self.matches(name) {
                    found.push(Reply::Bulk(name.to_vec()));

                    if V::HELD && !self.names_only {
                        found.push(Reply::Bulk(value.to_vec()));
                    }
                }
            })
        })
    }

    /// What `scan` finds from the cursor on, given how much to look at.
    pub(crate) fn page(&self, scan: impl FnOnce(u64, usize, &mut Vec<Reply>) -> u64) -> Reply {
        let mut found = Vec::new();
        let next = scan(self.cursor, self.count, &mut found);
        scan_page(next, found)
    }
}

/// The value of an option that is the only one a command takes. Said more than
/// once, the last one counts.
pub(crate) fn last_value<'a>(
    options: &'a [Bytes],
    word: &[u8],
) -> std::result::Result<Option<&'a Bytes>, Error> {
    let mut last = None;

    for pair in options.chunks(2) {
        match pair {
            [name, value] if name.eq_ignore_ascii_case(word) => last = Some(value),
            _ => return Err(Error::Syntax),
        }
    }

    Ok(last)
}

/// The reply of a `*SCAN`: where to go on from, and what was found.
pub(crate) fn scan_page(next: u64, found: Vec<Reply>) -> Reply {
    Reply::Array(vec![
        Reply::Bulk(next.to_string().into_bytes()),
        Reply::Array(found),
    ])
}

/// Clamps Redis-style inclusive indexes, where negatives count from the end.
pub fn range(start: i64, stop: i64, len: usize) -> (usize, usize) {
    let len = len as i64;
    let at = |i: i64| if i < 0 { i.saturating_add(len) } else { i };
    let start = at(start).clamp(0, len);
    let end = at(stop).saturating_add(1).clamp(start, len);
    (start as usize, (end - start) as usize)
}

/// `numkeys key... first|second [COUNT n]`, as the `*MPOP` commands take.
pub(crate) struct MultiPop<'a> {
    pub keys: &'a [Bytes],
    /// Whether the first of the two words was given.
    pub first: bool,
    pub count: usize,
}

impl<'a> MultiPop<'a> {
    pub(crate) fn parse(args: &'a [Bytes], words: [&str; 2]) -> std::result::Result<Self, Error> {
        let (numkeys, rest) = args.split_first().ok_or(Error::Syntax)?;
        let numkeys = parse_int(numkeys)
            .ok()
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n > 0)
            .ok_or(Error::Other("ERR numkeys should be greater than 0"))?;

        if numkeys >= rest.len() {
            return Err(Error::Syntax);
        }

        let (keys, rest) = rest.split_at(numkeys);
        let (word, rest) = rest.split_first().ok_or(Error::Syntax)?;
        let first = word.eq_ignore_ascii_case(words[0].as_bytes());

        if !first && !word.eq_ignore_ascii_case(words[1].as_bytes()) {
            return Err(Error::Syntax);
        }

        let count = match rest {
            [] => 1,
            [name, n] if name.eq_ignore_ascii_case(b"COUNT") => parse_int(n)
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|&n| n > 0)
                .ok_or(Error::Other("ERR count should be greater than 0"))?,
            _ => return Err(Error::Syntax),
        };

        Ok(Self { keys, first, count })
    }
}

/// How long a command that found nothing waits.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Timeout {
    /// Until there is something.
    Never,
    /// This long.
    After(Duration),
}

/// How many ms from `now` a waiting command is to be run again with no key of
/// it written, if it may then find something.
pub(crate) fn retry_after(db: &Db, args: &[Bytes], now: u64) -> Option<u64> {
    stream::claim_wait(db, args, now)
}

/// Reads how long `args` says to wait, where `blocks` says to look. `None` if
/// this call does not wait at all.
pub fn block_timeout(
    blocks: Blocks,
    args: &[Bytes],
) -> std::result::Result<Option<Timeout>, Error> {
    let text = match blocks {
        Blocks::Last => args.last(),
        Blocks::First => args.get(1),
        Blocks::Option => return stream::block_option(args),
    };
    seconds(text.ok_or(Error::Arity)?).map(Some)
}

/// A timeout in seconds, where 0 is for ever.
pub(crate) fn seconds(text: &[u8]) -> std::result::Result<Timeout, Error> {
    const INVALID: Error = Error::Other("ERR timeout is not a float or out of range");
    let seconds = parse_float(text).map_err(|_| INVALID)?;

    if seconds < 0.0 {
        return Err(Error::Other("ERR timeout is negative"));
    }

    // Bounded, so that adding it to the clock cannot overflow.
    if seconds > 1e12 {
        return Err(INVALID);
    }

    Ok(if seconds > 0.0 {
        Timeout::After(Duration::from_secs_f64(seconds))
    } else {
        Timeout::Never
    })
}

/// Puts what `args` leaves to be looked up when it first runs into `args`
/// itself, as a waiting command runs again.
pub(crate) fn settle(db: &Db, command: Command, args: &mut [Bytes]) {
    if command == Command::Stream(table::StreamCmd::Xread) {
        stream::settle(db, args);
    }
}

/// The reply to a command that does not exist.
pub fn unknown(args: &[Bytes]) -> Reply {
    // As much of each as Valkey tells.
    const MOST: usize = 128;
    let text =
        |a: &[u8], most: usize| String::from_utf8_lossy(&a[..a.len().min(most)]).into_owned();
    let (name, args) = args
        .split_first()
        .map_or_else(Default::default, |(n, rest)| (text(n, MOST), rest));
    let mut told = String::new();

    for arg in args {
        if told.len() >= MOST {
            break;
        }

        told += &format!("'{}' ", text(arg, MOST - told.len()));
    }

    Reply::Error(format!(
        "ERR unknown command '{name}', with args beginning with: {told}"
    ))
}

/// The reply to a wrong number of arguments.
pub fn wrong_arity(spec: &Spec) -> Reply {
    let name = spec.name.to_lowercase();
    Reply::Error(format!(
        "ERR wrong number of arguments for '{name}' command"
    ))
}

/// Looks up, checks and runs one non-empty command.
pub fn execute(ctx: &mut Context, args: &[Bytes]) -> Reply {
    match table::lookup(&args[0]) {
        None => unknown(args),
        Some(spec) if !spec.accepts(args.len()) => wrong_arity(spec),
        Some(spec) => run(ctx, spec.command, args),
    }
}

/// Runs a logged command again, which records nothing and expires nothing.
pub fn replay(dbs: &mut Databases, log: &mut Log, logged: &Logged) -> Reply {
    let args = &logged.args;

    match table::lookup(&args[0]) {
        None => unknown(args),
        Some(spec) if !spec.accepts(args.len()) => wrong_arity(spec),
        Some(spec) => {
            let before = LENIENT.replace(true);
            let reply = run_in(dbs, logged.db, REPLAY_TIME, log, spec.command, args);
            LENIENT.set(before);
            reply
        }
    }
}

/// Runs a command whose number of arguments has been checked.
pub fn run(ctx: &mut Context, command: Command, args: &[Bytes]) -> Reply {
    let result = match command {
        Command::Connection(c) => connection::execute(c, args),
        Command::Keys(c) => keys::execute(ctx, c, args),
        Command::String(c) => string::execute(ctx, c, args),
        Command::Hash(c) => hash::execute(ctx, c, args),
        Command::PathHash(c) => pathhash::execute(ctx, c, args),
        Command::List(c) => list::execute(ctx, c, args),
        Command::Set(c) => set::execute(ctx, c, args),
        Command::Hll(c) => hll::execute(ctx, c, args),
        Command::Geo(c) => geo::execute(ctx, c, args),
        Command::ZSet(c) => zset::execute(ctx, c, args),
        Command::Stream(c) => stream::execute(ctx, c, args),
        Command::Sort(c) => sort::execute(ctx, c, args),
        Command::Inspect(c) => inspect::execute(ctx, c, args),
        Command::Bitmap(c) => bits::execute(ctx, c, args),
        Command::Markdown(c) => markdown::execute(ctx, c, args),
        Command::Memory(c) => recall::execute(ctx, c, args),
        // The server narrows what a script may do to what its user may.
        Command::Script(ScriptCmd::Script) => script::manage(args),
        Command::Script(ScriptCmd::Eval | ScriptCmd::Evalsha) => script::eval(
            ctx,
            args,
            script::Gate::default(),
            &mut Vec::new(),
            &mut None,
        ),
        // These need the server.
        Command::Server(_) | Command::PubSub(_) | Command::Transaction(_) => {
            Err(Error::Other("ERR command is not allowed here"))
        }
    };

    result.unwrap_or_else(|e| match e {
        // Named, as when the count is refused before the command is run.
        Error::Arity => table::lookup(&args[0]).map_or_else(|| unknown(args), wrong_arity),
        e => Reply::Error(e.message().into()),
    })
}
