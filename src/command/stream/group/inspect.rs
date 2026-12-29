//! `XPENDING` and `XINFO`, which only look.

use super::super::{End, at_least_zero, entries_reply, entry_reply, id_reply, parse_bound};
use super::{no_group, with_group};
use crate::command::{Context, Error, ReplySize, Result, parse_int, typed};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{DedupStats, EntryLog, Fields, Group, StreamId};

/// `XPENDING key group [[IDLE ms] start end count [consumer]]`
pub(in crate::command::stream) fn pending(
    ctx: &mut Context,
    key: &[u8],
    name: &[u8],
    args: &[Bytes],
) -> Result {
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
                Reply::Array(vec![Reply::Bulk(name.to_vec()), Reply::Bulk(count)])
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

    // Only the part asked for is walked, so that paging through stays quick.
    let range = (start <= end).then_some(start..=end);
    let in_range: Box<dyn Iterator<Item = StreamId>> = match (range, consumer) {
        (None, _) => Box::new(std::iter::empty()),
        (Some(range), None) => Box::new(group.pending().range(range).map(|(&id, _)| id)),
        (Some(range), Some(name)) => {
            let held = group.consumers().get(name.as_slice());
            Box::new(
                held.into_iter()
                    .flat_map(move |c| c.pending().range(range.clone()).map(|(&id, _)| id)),
            )
        }
    };
    let rows = in_range
        .map(|id| (id, &group.pending()[&id]))
        .filter(|(_, entry)| now.saturating_sub(entry.delivered_at) >= idle)
        .take(count)
        .map(|(id, entry)| {
            Reply::Array(vec![
                id_reply(id),
                Reply::Bulk(entry.consumer.to_vec()),
                Reply::count(now.saturating_sub(entry.delivered_at)),
                Reply::count(entry.deliveries),
            ])
        });
    Ok(Reply::Array(rows.collect()))
}

fn field(name: &str, value: Reply) -> [Reply; 2] {
    [Reply::Bulk(name.as_bytes().to_vec()), value]
}

fn known(n: Option<u64>) -> Reply {
    n.map_or(Reply::Null, Reply::count)
}

/// How many entries `FULL` shows, unless told.
const FULL: usize = 10;

/// A group with its consumers and up to `count` of the entries they have.
fn group_reply(log: &EntryLog, name: &Bytes, group: &Group, count: usize) -> Reply {
    let pending = group.pending().iter().take(count).map(|(id, pending)| {
        Reply::Array(vec![
            id_reply(*id),
            Reply::Bulk(pending.consumer.to_vec()),
            Reply::count(pending.delivered_at),
            Reply::count(pending.deliveries),
        ])
    });
    let consumers = group.consumers().iter().map(|(name, consumer)| {
        let held = consumer.pending().keys().take(count);
        let held = held.filter_map(|id| Some((id, group.pending().get(id)?)));
        let held = held.map(|(id, pending)| {
            Reply::Array(vec![
                id_reply(*id),
                Reply::count(pending.delivered_at),
                Reply::count(pending.deliveries),
            ])
        });
        let active = consumer.active_at.map_or(Reply::Int(-1), Reply::count);
        let fields = [
            field("name", Reply::Bulk(name.to_vec())),
            field("seen-time", Reply::count(consumer.seen_at)),
            field("active-time", active),
            field("pel-count", Reply::count(consumer.pending().len() as u64)),
            field("pending", Reply::Array(held.collect())),
        ];
        Reply::Map(fields.into_iter().flatten().collect())
    });
    let fields = [
        field("name", Reply::Bulk(name.to_vec())),
        field("last-delivered-id", id_reply(group.last_delivered)),
        field("entries-read", known(group.entries_read)),
        field("lag", log.lag(group).map_or(Reply::Null, Reply::Int)),
        field("pel-count", Reply::count(group.pending().len() as u64)),
        field("pending", Reply::Array(pending.collect())),
        field("consumers", Reply::Array(consumers.collect())),
    ];
    Reply::Map(fields.into_iter().flatten().collect())
}

/// What `XINFO STREAM` adds for a stream with idempotent IDs.
fn dedup_fields(stats: DedupStats) -> impl Iterator<Item = [Reply; 2]> {
    [
        ("idmp-duration", u64::from(stats.config.duration_s)),
        ("idmp-maxsize", u64::from(stats.config.max_size)),
        ("pids-tracked", stats.producers as u64),
        ("iids-tracked", stats.ids as u64),
        ("iids-added", stats.added),
        ("iids-duplicates", stats.duplicates),
    ]
    .into_iter()
    .map(|(name, n)| field(name, Reply::count(n)))
}

/// What one `XINFO` asks about.
enum Query<'a> {
    Stream,
    /// The stream with its groups and consumers, and so many entries of each.
    Full(usize),
    Groups,
    Consumers(&'a [u8]),
}

impl<'a> Query<'a> {
    fn parse(subcommand: &[u8], rest: &'a [Bytes]) -> std::result::Result<Self, Error> {
        match (subcommand.to_ascii_uppercase().as_slice(), rest) {
            (b"STREAM", []) => Ok(Self::Stream),
            (b"STREAM", [full, options @ ..]) if full.eq_ignore_ascii_case(b"FULL") => {
                match options {
                    [] => Ok(Self::Full(FULL)),
                    [word, n] if word.eq_ignore_ascii_case(b"COUNT") => {
                        Ok(Self::Full(match parse_int(n)? {
                            0 => usize::MAX,
                            n => usize::try_from(n).unwrap_or(FULL),
                        }))
                    }
                    _ => Err(Error::Syntax),
                }
            }
            (b"GROUPS", []) => Ok(Self::Groups),
            (b"CONSUMERS", [group]) => Ok(Self::Consumers(group)),
            _ => Err(Error::Syntax),
        }
    }
}

/// `XINFO STREAM key`, `XINFO GROUPS key` or `XINFO CONSUMERS key group`
pub(in crate::command::stream) fn info(
    ctx: &mut Context,
    subcommand: &[u8],
    args: &[Bytes],
) -> Result {
    let (key, rest) = args.split_first().ok_or(Error::Arity)?;
    let query = Query::parse(subcommand, rest)?;
    let now = ctx.now;
    let Some(stream) = typed!(ctx, key, Stream) else {
        return Err(Error::Other("ERR no such key"));
    };
    let log = &stream.log;

    match query {
        Query::Stream => {
            let edge = |entry: Option<(StreamId, Fields)>| {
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
                    edge(log.range_back(StreamId::MIN, StreamId::MAX).next()),
                ),
            ];
            let dedup = stream.dedup.as_ref().map(|d| dedup_fields(d.stats(now)));
            let dedup = dedup.into_iter().flatten();
            Ok(Reply::Map(
                fields.into_iter().chain(dedup).flatten().collect(),
            ))
        }
        Query::Full(count) => {
            let entries = log.range(StreamId::MIN, StreamId::MAX).take(count);
            let first = log.range(StreamId::MIN, StreamId::MAX).next();
            let groups = stream.groups.iter();
            let groups = groups.map(|(name, group)| group_reply(log, name, group, count));
            let fields = [
                field("length", Reply::count(log.len() as u64)),
                field("last-generated-id", id_reply(log.last_id())),
                field("max-deleted-entry-id", id_reply(log.max_deleted())),
                field("entries-added", Reply::count(log.added())),
                field(
                    "recorded-first-entry-id",
                    id_reply(first.map_or(StreamId::MIN, |(id, _)| id)),
                ),
                field("entries", entries_reply(entries)),
                field("groups", Reply::Array(groups.collect())),
            ];
            let reply = Reply::Map(fields.into_iter().flatten().collect());
            ReplySize::default().add(reply.payload())?;
            Ok(reply)
        }
        Query::Groups => {
            let groups = stream.groups.iter().map(|(name, group)| {
                let fields = [
                    field("name", Reply::Bulk(name.to_vec())),
                    field("consumers", Reply::count(group.consumers().len() as u64)),
                    field("pending", Reply::count(group.pending().len() as u64)),
                    field("last-delivered-id", id_reply(group.last_delivered)),
                    field("entries-read", known(group.entries_read)),
                    field("lag", log.lag(group).map_or(Reply::Null, Reply::Int)),
                ];
                Reply::Map(fields.into_iter().flatten().collect())
            });
            Ok(Reply::Array(groups.collect()))
        }
        Query::Consumers(name) => {
            let Some(group) = stream.groups.get(name) else {
                return Err(no_group(key, name));
            };
            let consumers = group.consumers().iter().map(|(name, consumer)| {
                let inactive = consumer
                    .active_at
                    .map_or(-1, |at| now.saturating_sub(at) as i64);
                let fields = [
                    field("name", Reply::Bulk(name.to_vec())),
                    field("pending", Reply::count(consumer.pending().len() as u64)),
                    field("idle", Reply::count(now.saturating_sub(consumer.seen_at))),
                    field("inactive", Reply::Int(inactive)),
                ];
                Reply::Map(fields.into_iter().flatten().collect())
            });
            Ok(Reply::Array(consumers.collect()))
        }
    }
}
