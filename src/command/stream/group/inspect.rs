//! `XPENDING` and `XINFO`, which only look.

use super::super::{End, at_least_zero, entry_reply, id_reply, parse_bound};
use super::{no_group, with_group};
use crate::command::{Context, Error, Result, parse_int, typed};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{Fields, StreamId};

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

    // Only the part asked for is walked, so that paging through stays quick.
    let range = (start <= end).then_some(start..=end);
    let in_range: Box<dyn Iterator<Item = StreamId>> = match (range, consumer) {
        (None, _) => Box::new(std::iter::empty()),
        (Some(range), None) => Box::new(group.pending().range(range).map(|(&id, _)| id)),
        (Some(range), Some(name)) => {
            let held = group.consumers().get(name);
            Box::new(
                held.into_iter()
                    .flat_map(move |c| c.pending().range(range.clone()).copied()),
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
                Reply::Bulk(entry.consumer.clone()),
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

/// What one `XINFO` asks about.
enum Query<'a> {
    Stream,
    Groups,
    Consumers(&'a [u8]),
}

impl<'a> Query<'a> {
    fn parse(subcommand: &[u8], rest: &'a [Bytes]) -> std::result::Result<Self, Error> {
        match (subcommand.to_ascii_uppercase().as_slice(), rest) {
            (b"STREAM", []) => Ok(Self::Stream),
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
            Ok(Reply::Map(fields.into_iter().flatten().collect()))
        }
        Query::Groups => {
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
        Query::Consumers(name) => {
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
    }
}
