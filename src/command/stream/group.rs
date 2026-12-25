//! Consumer groups. What a read or a claim changes is logged as the claims and
//! group positions it amounts to, as replaying the read itself could give out
//! other entries.

use super::{
    End, Read, at_least_zero, entries_reply, entry_reply, id_reply, ids_reply, parse_bound,
    parse_id,
};
use crate::command::{Context, Error, Result, parse_int, typed, typed_or_insert};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{Group, Stream, StreamId};

fn no_group(key: &[u8], group: &[u8]) -> Error {
    Error::Named(format!(
        "NOGROUP No such key '{}' or consumer group '{}'",
        String::from_utf8_lossy(key),
        String::from_utf8_lossy(group)
    ))
}

/// The stream at `key`, which must have the group `name`.
fn with_group<'a>(
    ctx: &'a mut Context,
    key: &[u8],
    name: &[u8],
) -> std::result::Result<&'a mut Stream, Error> {
    match typed!(ctx, key, Stream) {
        Some(stream) if stream.groups.contains_key(name) => Ok(stream),
        _ => Err(no_group(key, name)),
    }
}

/// `XREADGROUP GROUP group consumer [COUNT n] [BLOCK ms] [NOACK] STREAMS key...
/// id...`, where the ID `>` asks for new entries, and any other for those the
/// consumer already has.
pub(super) fn read(ctx: &mut Context, args: &[Bytes]) -> Result {
    let wanted = Read::parse(args)?;
    let (group, consumer) = wanted.group.ok_or(Error::Syntax)?;
    let mut after = Vec::with_capacity(wanted.keys.len());

    // All are checked before any entry is given out.
    for (key, id) in wanted.keys.iter().zip(wanted.ids) {
        after.push(match id.as_slice() {
            b">" => None,
            b"$" => {
                return Err(Error::Other(
                    "ERR The $ ID is meaningless in the context of XREADGROUP",
                ));
            }
            id => Some(parse_id(id)?),
        });
        with_group(ctx, key, group)?;
    }

    let mut found = Vec::new();

    for (key, after) in wanted.keys.iter().zip(after) {
        let entries = match after {
            None => deliver_new(ctx, key, group, consumer, &wanted)?,
            Some(after) => Some(history(ctx, key, group, consumer, after, wanted.count)?),
        };

        if let Some(entries) = entries {
            found.push(Reply::Array(vec![Reply::Bulk(key.clone()), entries]));
        }
    }

    Ok(if found.is_empty() {
        Reply::NullArray
    } else {
        Reply::Array(found)
    })
}

/// Gives a consumer the entries its group has not had, if there are any.
fn deliver_new(
    ctx: &mut Context,
    key: &[u8],
    name: &[u8],
    consumer: &[u8],
    wanted: &Read,
) -> std::result::Result<Option<Reply>, Error> {
    let now = ctx.now;
    let stream = with_group(ctx, key, name)?;
    let Some((log, group)) = stream.group_mut(name) else {
        return Err(no_group(key, name));
    };
    let new_consumer = group.touch(consumer, now);
    let entries: Vec<_> = log.after(group.last_delivered).take(wanted.count).collect();
    let ids: Vec<StreamId> = entries.iter().map(|&(id, _)| id).collect();

    for &id in &ids {
        if !wanted.no_ack {
            group.assign(id, consumer, now, 1);
        }

        log.advance(group, id);
    }

    if !ids.is_empty() {
        group.mark_active(consumer, now);
    }

    let reply = (!ids.is_empty()).then(|| entries_reply(entries.into_iter()));
    let position = (group.last_delivered, group.entries_read);

    if new_consumer {
        ctx.log.xgroup_create_consumer(key, name, consumer);
    }

    if !ids.is_empty() {
        if !wanted.no_ack {
            for &id in &ids {
                ctx.log.xclaim(key, name, consumer, id, now, 1);
            }
        }

        ctx.log.xgroup_set_id(key, name, position.0, position.1);
    }

    Ok(reply)
}

/// The entries the consumer has after `after`, given to it once more. One since
/// deleted is nil.
fn history(
    ctx: &mut Context,
    key: &[u8],
    name: &[u8],
    consumer: &[u8],
    after: StreamId,
    count: usize,
) -> std::result::Result<Reply, Error> {
    let now = ctx.now;
    let stream = with_group(ctx, key, name)?;
    let Some((log, group)) = stream.group_mut(name) else {
        return Err(no_group(key, name));
    };
    let new_consumer = group.touch(consumer, now);
    let ids: Vec<StreamId> = group.consumers()[consumer]
        .pending()
        .iter()
        .copied()
        .filter(|&id| id > after)
        .take(count)
        .collect();
    let mut entries = Vec::with_capacity(ids.len());
    let mut given = Vec::new();

    for id in ids {
        let Some(fields) = log.get(id) else {
            entries.push(Reply::Array(vec![id_reply(id), Reply::NullArray]));
            continue;
        };
        let deliveries = group.pending()[&id].deliveries + 1;
        group.assign(id, consumer, now, deliveries);
        entries.push(entry_reply(id, fields));
        given.push((id, deliveries));
    }

    if new_consumer {
        ctx.log.xgroup_create_consumer(key, name, consumer);
    }

    for (id, deliveries) in given {
        ctx.log.xclaim(key, name, consumer, id, now, deliveries);
    }

    Ok(Reply::Array(entries))
}

/// `[ENTRIESREAD n]`, where -1 says it is not known.
fn entries_read(options: &[Bytes]) -> std::result::Result<Option<u64>, Error> {
    match options {
        [] => Ok(None),
        [word, n] if word.eq_ignore_ascii_case(b"ENTRIESREAD") => match parse_int(n)? {
            -1 => Ok(None),
            n => u64::try_from(n)
                .map(Some)
                .map_err(|_| Error::Other("ERR value for ENTRIESREAD must be positive or -1")),
        },
        _ => Err(Error::Syntax),
    }
}

/// An ID, or `$` for the newest of the stream.
fn position(text: &[u8], stream: Option<&Stream>) -> std::result::Result<StreamId, Error> {
    match text {
        b"$" => Ok(stream.map_or(StreamId::MIN, |s| s.log.last_id())),
        text => parse_id(text),
    }
}

/// `XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER key group ...`
pub(super) fn manage(ctx: &mut Context, sub: &[u8], args: &[Bytes]) -> Result {
    let [key, name, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let sub = sub.to_ascii_uppercase();
    let missing = Error::Other(
        "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may \
         want to use the MKSTREAM option to create an empty stream automatically.",
    );

    if sub == b"CREATE" {
        return create(ctx, key, name, rest, missing);
    }

    let now = ctx.now;
    let Some(stream) = typed!(ctx, key, Stream) else {
        return Err(missing);
    };

    if sub == b"DESTROY" && rest.is_empty() {
        let destroyed = stream.groups.remove(name).is_some();

        if destroyed {
            ctx.log.xgroup_destroy(key, name);
        }

        return Ok(Reply::Int(destroyed.into()));
    }

    let no_group = || {
        Error::Named(format!(
            "NOGROUP No such consumer group '{}' for key name '{}'",
            String::from_utf8_lossy(name),
            String::from_utf8_lossy(key)
        ))
    };
    let newest = stream.log.last_id();
    let Some(group) = stream.groups.get_mut(name) else {
        return Err(no_group());
    };

    match (sub.as_slice(), rest) {
        (b"SETID", [id, options @ ..]) => {
            let read = entries_read(options)?;
            let id = match id.as_slice() {
                b"$" => newest,
                id => parse_id(id)?,
            };
            group.last_delivered = id;
            group.entries_read = read;
            ctx.log.xgroup_set_id(key, name, id, read);
            Ok(Reply::ok())
        }
        (b"CREATECONSUMER", [consumer]) => {
            let new = group.touch(consumer, now);

            if new {
                ctx.log.xgroup_create_consumer(key, name, consumer);
            }

            Ok(Reply::Int(new.into()))
        }
        (b"DELCONSUMER", [consumer]) => {
            let existed = group.consumers().contains_key(consumer);
            let pending = group.remove_consumer(consumer);

            if existed {
                ctx.log.xgroup_delete_consumer(key, name, consumer);
            }

            Ok(Reply::count(pending))
        }
        _ => Err(Error::Syntax),
    }
}

/// `XGROUP CREATE key group id|$ [MKSTREAM] [ENTRIESREAD n]`
fn create(ctx: &mut Context, key: &[u8], name: &[u8], args: &[Bytes], missing: Error) -> Result {
    let (id, mut options) = args.split_first().ok_or(Error::Arity)?;
    let make = options
        .first()
        .is_some_and(|w| w.eq_ignore_ascii_case(b"MKSTREAM"));

    if make {
        options = &options[1..];
    }

    let read = entries_read(options)?;
    let existing = typed!(ctx, key, Stream);

    if existing.is_none() && !make {
        return Err(missing);
    }

    let id = position(id, existing.as_deref().map(|s| &**s))?;

    if existing.is_some_and(|s| s.groups.contains_key(name)) {
        return Err(Error::Other("BUSYGROUP Consumer Group name already exists"));
    }

    let group = Group::new(id, read);
    typed_or_insert!(ctx, key, Stream)
        .groups
        .insert(name.to_vec(), group);
    ctx.log.xgroup_create(key, name, id, read);
    Ok(Reply::ok())
}

/// `XACK key group id...`
pub(super) fn acknowledge(
    ctx: &mut Context,
    args: &[Bytes],
    key: &[u8],
    name: &[u8],
    ids: &[Bytes],
) -> Result {
    let ids = ids
        .iter()
        .map(|id| parse_id(id))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let Some(group) = typed!(ctx, key, Stream).and_then(|s| s.groups.get_mut(name)) else {
        return Ok(Reply::Int(0));
    };
    let count = ids.into_iter().filter(|&id| group.acknowledge(id)).count();

    if count > 0 {
        ctx.record(args);
    }

    Ok(Reply::count(count))
}

/// `XPENDING key group [[IDLE ms] start end count [consumer]]`
pub(super) fn pending(ctx: &mut Context, key: &[u8], name: &[u8], args: &[Bytes]) -> Result {
    let detail = match args {
        [] => None,
        args => {
            let (idle, args) = match args {
                [word, ms, rest @ ..] if word.eq_ignore_ascii_case(b"IDLE") => {
                    (at_least_zero(ms)?, rest)
                }
                args => (0, args),
            };
            let [start, end, count, consumer @ ..] = args else {
                return Err(Error::Syntax);
            };

            if consumer.len() > 1 {
                return Err(Error::Syntax);
            }

            let count = usize::try_from(parse_int(count)?.max(0)).map_err(|_| Error::Syntax)?;
            let start = parse_bound(start, End::Start)?;
            let end = parse_bound(end, End::Finish)?;
            Some((idle, start, end, count, consumer.first()))
        }
    };
    let now = ctx.now;
    let stream = with_group(ctx, key, name)?;
    let group = &stream.groups[name];

    let Some((idle, start, end, count, consumer)) = detail else {
        let edge = |id: Option<&StreamId>| id.map_or(Reply::Null, |&id| id_reply(id));
        let consumers: Vec<Reply> = group
            .consumers()
            .iter()
            .filter(|(_, c)| !c.pending().is_empty())
            .map(|(name, c)| {
                let count = c.pending().len().to_string().into_bytes();
                Reply::Array(vec![Reply::Bulk(name.clone()), Reply::Bulk(count)])
            })
            .collect();
        return Ok(Reply::Array(vec![
            Reply::count(group.pending().len()),
            edge(group.pending().keys().next()),
            edge(group.pending().keys().next_back()),
            if consumers.is_empty() {
                Reply::NullArray
            } else {
                Reply::Array(consumers)
            },
        ]));
    };

    let rows = group
        .pending()
        .iter()
        .filter(|&(&id, entry)| {
            id >= start
                && id <= end
                && consumer.is_none_or(|c| *c == entry.consumer)
                && now.saturating_sub(entry.delivered_at) >= idle
        })
        .take(count)
        .map(|(&id, entry)| {
            Reply::Array(vec![
                id_reply(id),
                Reply::Bulk(entry.consumer.clone()),
                Reply::count(now.saturating_sub(entry.delivered_at)),
                Reply::count(entry.deliveries),
            ])
        });
    Ok(Reply::Array(rows.collect()))
}

/// The options of `XCLAIM`, after the IDs.
#[derive(Default)]
struct ClaimOptions {
    /// When the entries count as delivered, if not now.
    time: Option<Delivered>,
    deliveries: Option<u64>,
    force: bool,
    just_ids: bool,
    last_delivered: Option<StreamId>,
}

#[derive(Clone, Copy)]
enum Delivered {
    /// `IDLE ms`
    Ago(u64),
    /// `TIME ms`
    At(u64),
}

impl ClaimOptions {
    fn parse(args: &[Bytes]) -> std::result::Result<Self, Error> {
        let mut parsed = Self::default();
        let mut args = args.iter();

        while let Some(word) = args.next() {
            let word = word.to_ascii_uppercase();

            if word == b"FORCE" {
                parsed.force = true;
                continue;
            }

            if word == b"JUSTID" {
                parsed.just_ids = true;
                continue;
            }

            let value = args.next().ok_or(Error::Syntax)?;

            match word.as_slice() {
                b"IDLE" => parsed.time = Some(Delivered::Ago(at_least_zero(value)?)),
                b"TIME" => parsed.time = Some(Delivered::At(at_least_zero(value)?)),
                b"RETRYCOUNT" => parsed.deliveries = Some(at_least_zero(value)?),
                b"LASTID" => parsed.last_delivered = Some(parse_id(value)?),
                _ => return Err(Error::Syntax),
            }
        }

        Ok(parsed)
    }

    /// The delivery time to record. `TIME` is not let into the future, except
    /// from a log, which is replayed without a clock.
    fn delivered_at(&self, now: u64, replaying: bool) -> u64 {
        match self.time {
            None => now,
            Some(Delivered::Ago(ago)) => now.saturating_sub(ago),
            Some(Delivered::At(at)) if replaying => at,
            Some(Delivered::At(at)) => at.min(now),
        }
    }
}

/// `XCLAIM key group consumer min-idle-ms id... [IDLE ms] [TIME ms]
/// [RETRYCOUNT n] [FORCE] [JUSTID] [LASTID id]`
pub(super) fn claim(
    ctx: &mut Context,
    key: &[u8],
    name: &[u8],
    consumer: &[u8],
    min_idle: &[u8],
    args: &[Bytes],
) -> Result {
    let min_idle = at_least_zero(min_idle)?;
    let ids: Vec<StreamId> = args.iter().map_while(|a| parse_id(a).ok()).collect();

    if ids.is_empty() {
        return Err(super::INVALID_ID);
    }

    let options = ClaimOptions::parse(&args[ids.len()..])?;
    let now = ctx.now;
    let delivered_at = options.delivered_at(now, ctx.is_replaying());
    let stream = with_group(ctx, key, name)?;
    let Some((log, group)) = stream.group_mut(name) else {
        return Err(no_group(key, name));
    };
    // The consumer is made whether or not anything is claimed.
    let new_consumer = group.touch(consumer, now);
    let mut claimed = Vec::new();
    let mut entries = Vec::new();
    let mut gone = Vec::new();

    if let Some(id) = options.last_delivered {
        group.last_delivered = group.last_delivered.max(id);
    }

    for id in ids {
        let held = group.pending().get(&id);
        let idle = held.map(|p| now.saturating_sub(p.delivered_at));
        let Some(fields) = log.get(id) else {
            // Deleted entries are not waited for any longer.
            if group.acknowledge(id) {
                gone.push(id);
            }

            continue;
        };
        let before = match held {
            Some(_) if idle.is_some_and(|idle| idle < min_idle) => continue,
            Some(pending) => pending.deliveries,
            None if options.force => 1,
            None => continue,
        };
        let deliveries = options
            .deliveries
            .unwrap_or(before + u64::from(!options.just_ids));
        group.assign(id, consumer, delivered_at, deliveries);
        group.mark_active(consumer, now);
        claimed.push((id, deliveries));
        entries.push(if options.just_ids {
            id_reply(id)
        } else {
            entry_reply(id, fields)
        });
    }

    let position = (group.last_delivered, group.entries_read);

    if new_consumer {
        ctx.log.xgroup_create_consumer(key, name, consumer);
    }

    for (id, deliveries) in claimed {
        ctx.log
            .xclaim(key, name, consumer, id, delivered_at, deliveries);
    }

    if !gone.is_empty() {
        ctx.log.xack(key, name, &gone);
    }

    if options.last_delivered.is_some() {
        ctx.log.xgroup_set_id(key, name, position.0, position.1);
    }

    Ok(Reply::Array(entries))
}

/// `XAUTOCLAIM key group consumer min-idle-ms start [COUNT n] [JUSTID]`
pub(super) fn auto_claim(
    ctx: &mut Context,
    key: &[u8],
    name: &[u8],
    consumer: &[u8],
    min_idle: &[u8],
    start: &[u8],
    args: &[Bytes],
) -> Result {
    let min_idle = at_least_zero(min_idle)?;
    let start = parse_bound(start, End::Start)?;
    let (mut count, mut just_ids) = (100_usize, false);
    let mut args = args.iter();

    while let Some(word) = args.next() {
        if word.eq_ignore_ascii_case(b"JUSTID") {
            just_ids = true;
        } else if word.eq_ignore_ascii_case(b"COUNT") {
            count = usize::try_from(parse_int(args.next().ok_or(Error::Syntax)?)?)
                .ok()
                .filter(|&n| n > 0 && n <= 1 << 20)
                .ok_or(Error::Other("ERR COUNT must be > 0"))?;
        } else {
            return Err(Error::Syntax);
        }
    }

    let now = ctx.now;
    let stream = with_group(ctx, key, name)?;
    let Some((log, group)) = stream.group_mut(name) else {
        return Err(no_group(key, name));
    };
    // Looking at ten times what is wanted bounds the work.
    let looked: Vec<StreamId> = group
        .pending()
        .range(start..)
        .map(|(&id, _)| id)
        .take(count * 10 + 1)
        .collect();
    let new_consumer = group.touch(consumer, now);
    let mut looked = looked.into_iter();
    let (mut claimed, mut entries, mut gone) = (Vec::new(), Vec::new(), Vec::new());
    let mut cursor = StreamId::MIN;

    for (seen, id) in looked.by_ref().enumerate() {
        if seen >= count * 10 || claimed.len() + gone.len() >= count {
            cursor = id;
            break;
        }

        let Some(fields) = log.get(id) else {
            group.acknowledge(id);
            gone.push(id);
            continue;
        };
        let pending = &group.pending()[&id];

        if now.saturating_sub(pending.delivered_at) < min_idle {
            continue;
        }

        let deliveries = pending.deliveries + u64::from(!just_ids);
        group.assign(id, consumer, now, deliveries);
        group.mark_active(consumer, now);
        claimed.push((id, deliveries));
        entries.push(if just_ids {
            id_reply(id)
        } else {
            entry_reply(id, fields)
        });
    }

    if new_consumer {
        ctx.log.xgroup_create_consumer(key, name, consumer);
    }

    for (id, deliveries) in claimed {
        ctx.log.xclaim(key, name, consumer, id, now, deliveries);
    }

    if !gone.is_empty() {
        ctx.log.xack(key, name, &gone);
    }

    Ok(Reply::Array(vec![
        id_reply(cursor),
        Reply::Array(entries),
        ids_reply(&gone),
    ]))
}

fn field(name: &str, value: Reply) -> [Reply; 2] {
    [Reply::Bulk(name.as_bytes().to_vec()), value]
}

fn known(n: Option<u64>) -> Reply {
    n.map_or(Reply::Null, Reply::count)
}

/// `XINFO STREAM key`, `XINFO GROUPS key` or `XINFO CONSUMERS key group`
pub(super) fn info(ctx: &mut Context, sub: &[u8], args: &[Bytes]) -> Result {
    let sub = sub.to_ascii_uppercase();
    let (key, rest) = args.split_first().ok_or(Error::Arity)?;
    let now = ctx.now;
    let Some(stream) = typed!(ctx, key, Stream) else {
        return Err(Error::Other("ERR no such key"));
    };
    let log = &stream.log;

    match (sub.as_slice(), rest) {
        (b"STREAM", []) => {
            let edge = |entry: Option<(StreamId, &crate::pack::Pack)>| {
                entry.map_or(Reply::Null, |(id, fields)| entry_reply(id, fields))
            };
            let first = log.range(StreamId::MIN, StreamId::MAX).next();
            let first_id = first.map_or(StreamId::MIN, |(id, _)| id);
            let fields = [
                field("length", Reply::count(log.len() as u64)),
                field("last-generated-id", id_reply(log.last_id())),
                field("max-deleted-entry-id", id_reply(log.max_deleted())),
                field("entries-added", Reply::count(log.added())),
                field("recorded-first-entry-id", id_reply(first_id)),
                field("groups", Reply::count(stream.groups.len() as u64)),
                field("first-entry", edge(first)),
                field(
                    "last-entry",
                    edge(log.range(StreamId::MIN, StreamId::MAX).next_back()),
                ),
            ];
            Ok(Reply::Map(fields.into_iter().flatten().collect()))
        }
        (b"GROUPS", []) => {
            let groups = stream.groups.iter().map(|(name, group)| {
                let fields = [
                    field("name", Reply::Bulk(name.clone())),
                    field("consumers", Reply::count(group.consumers().len() as u64)),
                    field("pending", Reply::count(group.pending().len() as u64)),
                    field("last-delivered-id", id_reply(group.last_delivered)),
                    field("entries-read", known(group.entries_read)),
                    field("lag", known(log.lag(group))),
                ];
                Reply::Map(fields.into_iter().flatten().collect())
            });
            Ok(Reply::Array(groups.collect()))
        }
        (b"CONSUMERS", [name]) => {
            let Some(group) = stream.groups.get(name) else {
                return Err(no_group(key, name));
            };
            let consumers = group.consumers().iter().map(|(name, consumer)| {
                let inactive = consumer
                    .active_at
                    .map_or(-1, |at| now.saturating_sub(at) as i64);
                let fields = [
                    field("name", Reply::Bulk(name.clone())),
                    field("pending", Reply::count(consumer.pending().len() as u64)),
                    field("idle", Reply::count(now.saturating_sub(consumer.seen_at))),
                    field("inactive", Reply::Int(inactive)),
                ];
                Reply::Map(fields.into_iter().flatten().collect())
            });
            Ok(Reply::Array(consumers.collect()))
        }
        _ => Err(Error::Syntax),
    }
}
