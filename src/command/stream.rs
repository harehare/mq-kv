//! Adding to streams and reading them by position. Each command's arguments are
//! read into types first, so that nothing is changed if one is wrong.

mod delete;
mod group;
mod idempotency;

use idempotency::Idempotent;
pub(crate) use idempotency::{config_command, record_command};

use super::table::{StreamCmd, streams_at};
use super::{
    Context, Error, ReplySize, Result, Timeout, bulks, last_value, parse_int, typed,
    typed_or_insert,
};
use crate::db::{Bytes, Db, Value};
use crate::resp::Reply;
use crate::stream::{EntryLog, Fields, Group, MAX_FIELDS, StreamId, Trim};

const INVALID_ID: Error =
    Error::Other("ERR Invalid stream ID specified as stream command argument");

/// A part of an ID: a whole number, to which Valkey lets a `+` be put.
fn unsigned(text: &[u8]) -> Option<u64> {
    let digits = text.strip_prefix(b"+").unwrap_or(text);

    if !digits.first().is_some_and(u8::is_ascii_digit) {
        return None;
    }

    std::str::from_utf8(text).ok()?.parse().ok()
}

/// `ms-seq`, or `ms` alone with `seq` for the rest.
fn parse_id_or(text: &[u8], seq: u64) -> std::result::Result<StreamId, Error> {
    let mut parts = text.splitn(2, |&b| b == b'-');
    let ms = parts.next().and_then(unsigned);
    let seq = match parts.next() {
        Some(part) => unsigned(part),
        None => Some(seq),
    };
    Ok(StreamId::new(ms.ok_or(INVALID_ID)?, seq.ok_or(INVALID_ID)?))
}

fn parse_id(text: &[u8]) -> std::result::Result<StreamId, Error> {
    parse_id_or(text, 0)
}

/// One end of a range of IDs.
#[derive(Clone, Copy)]
enum End {
    Start,
    Finish,
}

/// `-`, `+`, an ID, or `(` and an ID that is left out.
fn parse_bound(text: &[u8], end: End) -> std::result::Result<StreamId, Error> {
    let seq = match end {
        End::Start => 0,
        End::Finish => u64::MAX,
    };

    match text {
        b"-" => Ok(StreamId::MIN),
        b"+" => Ok(StreamId::MAX),
        [b'(', rest @ ..] => {
            let id = parse_id_or(rest, seq)?;

            match end {
                End::Start => id
                    .next()
                    .ok_or(Error::Other("ERR invalid start ID for the interval")),
                End::Finish => id
                    .previous()
                    .ok_or(Error::Other("ERR invalid end ID for the interval")),
            }
        }
        text => parse_id_or(text, seq),
    }
}

/// An entry as `[id, [field, value, ...]]`.
fn entry_reply(id: StreamId, fields: Fields) -> Reply {
    let fields = fields.iter().map(|item| Reply::Bulk(item.to_vec()));
    Reply::Array(vec![id_reply(id), Reply::Array(fields.collect())])
}

fn id_reply(id: StreamId) -> Reply {
    Reply::Bulk(id.to_string().into_bytes())
}

fn entries_reply<'a>(entries: impl Iterator<Item = (StreamId, Fields<'a>)>) -> Reply {
    Reply::Array(
        entries
            .map(|(id, fields)| entry_reply(id, fields))
            .collect(),
    )
}

fn at_least_zero(text: &[u8]) -> std::result::Result<u64, Error> {
    u64::try_from(parse_int(text)?).map_err(|_| Error::Other("ERR value is out of range"))
}

/// `MAXLEN|MINID [=|~] threshold [LIMIT count]` from the start of `args`,
/// returning it and what follows.
///
/// `~` allows cutting less than asked for; here it is always cut exactly.
fn parse_trim(args: &[Bytes]) -> std::result::Result<Option<(Trim, &[Bytes])>, Error> {
    let Some((word, mut rest)) = args.split_first() else {
        return Ok(None);
    };
    let by_length = word.eq_ignore_ascii_case(b"MAXLEN");

    if !by_length && !word.eq_ignore_ascii_case(b"MINID") {
        return Ok(None);
    }

    let approximate = rest.first().is_some_and(|w| w == b"~");

    if approximate || rest.first().is_some_and(|w| w == b"=") {
        rest = &rest[1..];
    }

    let (threshold, mut rest) = rest.split_first().ok_or(Error::Syntax)?;
    let trim = if by_length {
        let len = u64::try_from(parse_int(threshold)?)
            .map_err(|_| Error::Other("ERR The MAXLEN argument must be >= 0."))?;
        Trim::MaxLen(len)
    } else {
        Trim::MinId(parse_id(threshold)?)
    };

    if let [word, limit, after @ ..] = rest
        && word.eq_ignore_ascii_case(b"LIMIT")
    {
        if !approximate {
            return Err(Error::Other(
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ));
        }

        at_least_zero(limit)?;
        rest = after;
    }

    Ok(Some((trim, rest)))
}

/// The ID `XADD` asks for.
#[derive(Clone, Copy)]
enum NewId {
    /// `*`
    Auto,
    /// `ms-*`
    AutoSeq(u64),
    Exact(StreamId),
}

impl NewId {
    fn parse(text: &[u8]) -> std::result::Result<Self, Error> {
        if text == b"*" {
            return Ok(Self::Auto);
        }

        if let Some(ms) = text.strip_suffix(b"-*") {
            return Ok(Self::AutoSeq(unsigned(ms).ok_or(INVALID_ID)?));
        }

        let id = parse_id(text)?;

        if id == StreamId::MIN {
            return Err(Error::Other(
                "ERR The ID specified in XADD must be greater than 0-0",
            ));
        }

        Ok(Self::Exact(id))
    }

    /// The ID an entry added to `log` at `now` gets.
    fn resolve(self, log: &EntryLog, now: u64) -> std::result::Result<StreamId, Error> {
        const SMALLER: Error = Error::Other(
            "ERR The ID specified in XADD is equal or smaller than the target stream top item",
        );
        const FULL: Error = Error::Other(
            "ERR The stream has exhausted the last possible ID, unable to add more items",
        );
        let last = log.last_id();

        match self {
            _ if last == StreamId::MAX => Err(FULL),
            Self::Auto => log.next_id(now).ok_or(FULL),
            Self::AutoSeq(ms) if ms > last.ms => Ok(StreamId::new(ms, 0)),
            Self::AutoSeq(ms) if ms == last.ms => {
                let seq = last.seq.checked_add(1).ok_or(SMALLER)?;
                Ok(StreamId::new(ms, seq))
            }
            Self::Exact(id) if id > last => Ok(id),
            Self::AutoSeq(_) | Self::Exact(_) => Err(SMALLER),
        }
    }
}

/// `XADD key [NOMKSTREAM] [IDMP pid iid|IDMPAUTO pid] [MAXLEN|MINID ...] *|id
/// field value [field value ...]`
struct Add<'a> {
    create: bool,
    idempotent: Option<Idempotent<'a>>,
    trim: Option<Trim>,
    id: NewId,
    fields: &'a [Bytes],
}

impl<'a> Add<'a> {
    fn parse(mut args: &'a [Bytes]) -> std::result::Result<Self, Error> {
        let (mut create, mut trim, mut idempotent) = (true, None, None);

        loop {
            if let Some((found, rest)) = parse_trim(args)? {
                (trim, args) = (Some(found), rest);
                continue;
            }

            let (word, rest) = args.split_first().ok_or(Error::Arity)?;
            args = rest;

            if word.eq_ignore_ascii_case(b"NOMKSTREAM") {
                create = false;
                continue;
            }

            if let Some((found, rest)) = Idempotent::parse(word, args)? {
                (idempotent, args) = (Some(found), rest);
                continue;
            }

            let id = NewId::parse(word)?;

            if args.is_empty() || !args.len().is_multiple_of(2) {
                return Err(Error::Arity);
            }

            if args.len() / 2 > MAX_FIELDS {
                return Err(Error::Other("ERR too many fields in one entry"));
            }

            if idempotent.is_some() && !matches!(id, NewId::Auto) {
                return Err(Error::Other(
                    "ERR IDMP/IDMPAUTO can be used only with auto-generated IDs",
                ));
            }

            return Ok(Self {
                create,
                idempotent,
                trim,
                id,
                fields: args,
            });
        }
    }
}

fn add(ctx: &mut Context, key: &[u8], args: &[Bytes]) -> Result {
    let wanted = Add::parse(args)?;
    let now = ctx.now;
    let producer = wanted
        .idempotent
        .map(|idempotent| idempotent.id(wanted.fields));
    // One seen before is answered with the entry it added, and nothing changes.
    if let Some((pid, iid)) = &producer
        && let Some(stream) = typed!(ctx, key, Stream)
        && let Some(id) = stream.dedup.as_mut().and_then(|d| d.find(pid, iid, now))
    {
        return Ok(id_reply(id));
    }

    // Settled before anything is made, so that a refused ID changes nothing.
    let id = match typed!(ctx, key, Stream) {
        Some(stream) => wanted.id.resolve(&stream.log, now)?,
        None if wanted.create => wanted.id.resolve(&EntryLog::default(), now)?,
        None => return Ok(Reply::Null),
    };

    let stream = typed_or_insert!(ctx, key, Stream);
    stream
        .log
        .append(id, wanted.fields.iter().map(Vec::as_slice));
    let cut = wanted.trim.map_or(0, |trim| stream.log.trim(trim));
    let len = stream.log.len();

    if let Some((pid, iid)) = &producer {
        let dedup = stream.dedup.get_or_insert_default();
        dedup.remember(pid, iid, id, now);
    }

    ctx.log.xadd(key, id, wanted.fields);

    if let Some((pid, iid)) = &producer {
        ctx.record(&idempotency::record_command(key, pid, iid, id, now));
    }

    if cut > 0 {
        ctx.log.xtrim(key, len);
    }

    Ok(id_reply(id))
}

/// `XRANGE key start end [COUNT n]`, or reversed with the ends swapped.
fn range(ctx: &mut Context, args: &[Bytes], reverse: bool) -> Result {
    let [_, key, first, second, options @ ..] = args else {
        return Err(Error::Arity);
    };
    let (start, end) = if reverse {
        (second, first)
    } else {
        (first, second)
    };
    let (start, end) = (
        parse_bound(start, End::Start)?,
        parse_bound(end, End::Finish)?,
    );
    let count = last_value(options, b"COUNT")?
        .map(|n| usize::try_from(parse_int(n)?.max(0)).map_err(|_| Error::Syntax))
        .transpose()?;
    let Some(stream) = typed!(ctx, key, Stream) else {
        return Ok(Reply::Array(Vec::new()));
    };

    if count == Some(0) {
        return Ok(Reply::NullArray);
    }

    let count = count.unwrap_or(usize::MAX);
    Ok(if reverse {
        entries_reply(stream.log.range_back(start, end).take(count))
    } else {
        entries_reply(stream.log.range(start, end).take(count))
    })
}

/// What `XREAD` and `XREADGROUP` are asked.
struct Read<'a> {
    /// The group and the consumer, for `XREADGROUP`.
    group: Option<(&'a Bytes, &'a Bytes)>,
    count: usize,
    block: Option<Timeout>,
    no_ack: bool,
    /// How long in ms a pending entry has to have waited for `XREADGROUP` to
    /// take it over, with `CLAIM`.
    claim: Option<u64>,
    keys: &'a [Bytes],
    /// One for each key.
    ids: &'a [Bytes],
}

impl<'a> Read<'a> {
    fn parse(args: &'a [Bytes]) -> std::result::Result<Self, Error> {
        let streams = streams_at(args).ok_or(Error::Syntax)?;
        let (options, rest) = args.split_at(streams);
        let rest = &rest[1..];

        if rest.is_empty() || !rest.len().is_multiple_of(2) {
            return Err(Error::Other(
                "ERR Unbalanced list of streams: for each stream key an ID or '$' must be \
                 specified.",
            ));
        }

        let (keys, ids) = rest.split_at(rest.len() / 2);
        let mut read = Self {
            group: None,
            count: usize::MAX,
            block: None,
            no_ack: false,
            claim: None,
            keys,
            ids,
        };
        let mut options = options.iter().skip(1);

        while let Some(option) = options.next() {
            if option.eq_ignore_ascii_case(b"COUNT") {
                let count = parse_int(options.next().ok_or(Error::Syntax)?)?;
                // None or less means all.
                read.count = usize::try_from(count)
                    .ok()
                    .filter(|&n| n > 0)
                    .unwrap_or(usize::MAX);
            } else if option.eq_ignore_ascii_case(b"BLOCK") {
                read.block = Some(timeout(options.next().ok_or(Error::Syntax)?)?);
            } else if option.eq_ignore_ascii_case(b"CLAIM") {
                read.claim = Some(min_idle(options.next().ok_or(Error::Syntax)?)?);
            } else if option.eq_ignore_ascii_case(b"NOACK") {
                read.no_ack = true;
            } else if option.eq_ignore_ascii_case(b"GROUP") {
                let group = options.next().ok_or(Error::Syntax)?;
                read.group = Some((group, options.next().ok_or(Error::Syntax)?));
            } else {
                return Err(Error::Syntax);
            }
        }

        Ok(read)
    }
}

/// The time of `CLAIM`, in ms.
fn min_idle(text: &[u8]) -> std::result::Result<u64, Error> {
    let millis = parse_int(text)
        .map_err(|_| Error::Other("ERR min-idle-time is not an integer or out of range"))?;
    u64::try_from(millis).map_err(|_| Error::Other("ERR min-idle-time must be a positive integer"))
}

/// How many ms from `now` a waiting `XREADGROUP ... CLAIM` is to look again, as
/// by then a pending entry may have waited long enough. `None` without `CLAIM`.
pub(super) fn claim_wait(db: &Db, args: &[Bytes], now: u64) -> Option<u64> {
    // With nothing pending, what is given out from here on is not due before
    // the whole time has passed.
    const SOONEST: u64 = 10;

    let read = Read::parse(args).ok()?;
    let (min_idle, (group, _)) = (read.claim?.min(1 << 50), read.group?);
    let waits = read.keys.iter().zip(read.ids).filter(|(_, id)| *id == b">");

    waits
        .map(|(key, _)| {
            let oldest = match db.value(key) {
                Some(Value::Stream(stream)) => {
                    stream.groups.get(group).and_then(Group::oldest_delivery)
                }
                _ => None,
            };
            match oldest {
                Some(at) => at.saturating_add(min_idle).saturating_sub(now).max(1),
                None => min_idle.max(SOONEST),
            }
        })
        .min()
}

/// A `BLOCK` time in ms, where 0 is for ever.
fn timeout(text: &[u8]) -> std::result::Result<Timeout, Error> {
    let millis = parse_int(text)
        .map_err(|_| Error::Other("ERR timeout is not an integer or out of range"))?;
    let millis = u64::try_from(millis).map_err(|_| Error::Other("ERR timeout is negative"))?;

    Ok(match millis {
        0 => Timeout::Never,
        // Bounded, so that adding it to the clock cannot overflow.
        millis => Timeout::After(std::time::Duration::from_millis(millis.min(1 << 50))),
    })
}

/// The `BLOCK` option of a read.
pub(super) fn block_option(args: &[Bytes]) -> std::result::Result<Option<Timeout>, Error> {
    Ok(Read::parse(args)?.block)
}

/// Replaces each `$` of an `XREAD` with the ID it stands for now.
pub(super) fn settle(db: &Db, args: &mut [Bytes]) {
    let Ok(read) = Read::parse(args) else {
        return;
    };
    let (count, grouped) = (read.keys.len(), read.group.is_some());
    let first_id = args.len() - count;

    for i in first_id..args.len() {
        let stream = match db.value(&args[i - count]) {
            Some(Value::Stream(stream)) => Some(stream),
            _ => None,
        };
        // `+` of a stream without entries waits for what is added, as `$` does.
        let waits = args[i] == b"$"
            || args[i] == b"+" && !grouped && stream.is_none_or(|s| s.log.is_empty());

        if waits {
            let last = stream.map_or(StreamId::MIN, |stream| stream.log.last_id());
            args[i] = last.to_string().into_bytes();
        }
    }
}

/// Where an `XREAD` of a stream begins.
enum From {
    New,
    Last,
    After(StreamId),
}

/// `XREAD [COUNT n] [BLOCK ms] STREAMS key... id...`
fn read(ctx: &mut Context, args: &[Bytes]) -> Result {
    let wanted = Read::parse(args)?;

    if wanted.claim.is_some() && wanted.group.is_none() {
        return Err(Error::Other(
            "ERR The CLAIM option is only supported by XREADGROUP. You called XREAD instead.",
        ));
    }

    if wanted.group.is_some() || wanted.no_ack {
        return Err(Error::Syntax);
    }

    let mut found = Vec::new();
    // A stream may be named more than once.
    let mut size = ReplySize::default();

    for (key, id) in wanted.keys.iter().zip(wanted.ids) {
        // `$` is only what is added from now on: nothing, the first time. `+` is
        // the last entry there is.
        let from = match id.as_slice() {
            b"$" => From::New,
            b"+" => From::Last,
            id => From::After(parse_id(id)?),
        };
        let Some(stream) = typed!(ctx, key, Stream) else {
            continue;
        };
        let after = match from {
            From::New => continue,
            From::After(id) => id,
            From::Last => {
                let mut newest = stream.log.range_back(StreamId::MIN, StreamId::MAX);
                // No entry is `0-0`, so there is an ID before each.
                match newest.next().and_then(|(id, _)| id.previous()) {
                    Some(before) => before,
                    None => continue,
                }
            }
        };
        let mut entries = stream.log.after(after).take(wanted.count).peekable();

        if entries.peek().is_some() {
            let reply = entries_reply(entries);
            size.add(reply.payload())?;
            found.push(Reply::Array(vec![Reply::Bulk(key.clone()), reply]));
        }
    }

    Ok(if found.is_empty() {
        Reply::NullArray
    } else {
        Reply::Array(found)
    })
}

fn delete(ctx: &mut Context, args: &[Bytes], key: &[u8], ids: &[Bytes]) -> Result {
    // Without a stream, the IDs are not looked at.
    if typed!(ctx, key, Stream).is_none() {
        return Ok(Reply::Int(0));
    }

    let ids = ids
        .iter()
        .map(|id| parse_id(id))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let Some(stream) = typed!(ctx, key, Stream) else {
        return Ok(Reply::Int(0));
    };
    let deleted = ids.into_iter().filter(|&id| stream.log.delete(id)).count();

    if deleted > 0 {
        ctx.record(args);
    }

    Ok(Reply::count(deleted))
}

/// `XTRIM key MAXLEN|MINID [=|~] threshold [LIMIT count]`
fn trim(ctx: &mut Context, key: &[u8], options: &[Bytes]) -> Result {
    // `LIMIT` may also come first.
    let options = match options {
        [word, limit, trim @ ..] if word.eq_ignore_ascii_case(b"LIMIT") && !trim.is_empty() => {
            &[trim, &[word.clone(), limit.clone()]].concat()
        }
        _ => options,
    };
    let Some((trim, [])) = parse_trim(options)? else {
        return Err(Error::Syntax);
    };
    let Some(stream) = typed!(ctx, key, Stream) else {
        return Ok(Reply::Int(0));
    };
    let (cut, len) = (stream.log.trim(trim), stream.log.len());

    if cut > 0 {
        ctx.log.xtrim(key, len);
    }

    Ok(Reply::count(cut))
}

/// `XSETID key last-id [ENTRIESADDED n] [MAXDELETEDID id]`
fn set_id(ctx: &mut Context, args: &[Bytes], key: &[u8], last: &[u8], rest: &[Bytes]) -> Result {
    let replaying = ctx.is_replaying();
    let last = parse_id(last)?;
    let (mut added, mut max_deleted) = (None, None);

    for option in rest.chunks(2) {
        let [name, value] = option else {
            return Err(Error::Syntax);
        };

        if name.eq_ignore_ascii_case(b"ENTRIESADDED") {
            let count = u64::try_from(parse_int(value)?);
            added = Some(count.map_err(|_| Error::Other("ERR entries_added must be positive"))?);
        } else if name.eq_ignore_ascii_case(b"MAXDELETEDID") {
            max_deleted = Some(parse_id(value)?);
        } else {
            return Err(Error::Syntax);
        }
    }

    let Some(stream) = typed!(ctx, key, Stream) else {
        return Err(Error::Other("ERR no such key"));
    };

    if added.is_some_and(|added| added < stream.log.len() as u64) {
        return Err(Error::Other(
            "ERR The entries_added specified in XSETID is smaller than the target stream length",
        ));
    }

    if max_deleted.is_some_and(|id| id > last) {
        return Err(Error::Other(
            "ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id",
        ));
    }

    // A rewritten log deletes entries that had been trimmed, which may be after
    // an ID that was since lowered.
    if !replaying && last < stream.log.max_deleted() {
        return Err(Error::Other(
            "ERR The ID specified in XSETID is smaller than current max_deleted_entry_id",
        ));
    }

    if !stream.log.set_counters(last, added, max_deleted) {
        return Err(Error::Other(
            "ERR The ID specified in XSETID is smaller than the target stream top item",
        ));
    }

    ctx.record(args);
    Ok(Reply::ok())
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: StreamCmd, args: &[Bytes]) -> Result {
    use StreamCmd as C;

    match (command, args) {
        (C::Xadd, [_, key, rest @ ..]) => add(ctx, key, rest),
        (C::Xlen, [_, key]) => Ok(Reply::count(
            typed!(ctx, key, Stream).map_or(0, |s| s.log.len()),
        )),
        (C::Xrange, _) => range(ctx, args, false),
        (C::Xrevrange, _) => range(ctx, args, true),
        (C::Xdelex, [_, key, rest @ ..]) => delete::execute(ctx, key, None, rest),
        (C::Xackdel, [_, key, group, rest @ ..]) => delete::execute(ctx, key, Some(group), rest),
        (C::Xdel, [_, key, ids @ ..]) => delete(ctx, args, key, ids),
        (C::Xtrim, [_, key, options @ ..]) => trim(ctx, key, options),
        (C::Xsetid, [_, key, last, rest @ ..]) => set_id(ctx, args, key, last, rest),
        (C::Xcfgset, [_, key, options @ ..]) => idempotency::configure(ctx, args, key, options),
        (C::Xread, _) => read(ctx, args),
        (C::Xreadgroup, _) => group::read(ctx, args),
        (C::Xgroup, [_, sub, rest @ ..]) => group::manage(ctx, sub, rest),
        (C::Xack, [_, key, name, ids @ ..]) => group::acknowledge(ctx, args, key, name, ids),
        (C::Xpending, [_, key, name, rest @ ..]) => group::pending(ctx, key, name, rest),
        (C::Xclaim, [_, key, name, consumer, idle, rest @ ..]) => {
            group::claim(ctx, key, name, consumer, idle, rest)
        }
        (C::Xautoclaim, [_, key, name, consumer, idle, start, rest @ ..]) => {
            group::auto_claim(ctx, key, name, consumer, idle, start, rest)
        }
        (C::Xinfo, [_, sub, rest @ ..]) => group::info(ctx, sub, rest),
        _ => Err(Error::Arity),
    }
}

/// An array of IDs.
fn ids_reply(ids: &[StreamId]) -> Reply {
    bulks(ids.iter().map(StreamId::to_string))
}
