//! `XREADGROUP`: giving a consumer new entries, or those it has again.

use std::ops::Bound;

use super::super::{Read, entry_reply, id_reply, parse_id};
use super::{no_group, with_group};
use crate::command::{Context, Error, Result};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{Fields, StreamId, count_up};

/// `XREADGROUP GROUP group consumer [COUNT n] [BLOCK ms] [CLAIM ms] [NOACK]
/// STREAMS key... id...`, where the ID `>` asks for new entries, and any other
/// for those the consumer already has. With `CLAIM`, `>` first takes over the
/// pending entries that have waited that long, and tells of each entry how long
/// it waited and how often it had been given out.
pub(in crate::command::stream) fn read(ctx: &mut Context, args: &[Bytes]) -> Result {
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
        with_group(ctx, key, group).map_err(in_read)?;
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

/// An entry taken over, and what is logged and replied of it.
struct Claimed {
    id: StreamId,
    deliveries: u64,
}

/// An entry as `CLAIM` replies it: with the ms it waited and how often it had
/// been given out, both 0 for a new one.
fn with_delivery(id: StreamId, fields: Fields, idle: u64, deliveries: u64) -> Reply {
    let number = |n| Reply::Int(i64::try_from(n).unwrap_or(i64::MAX));
    let Reply::Array(mut entry) = entry_reply(id, fields) else {
        return Reply::NullArray;
    };
    entry.extend([number(idle), number(deliveries)]);
    Reply::Array(entry)
}

/// Gives a consumer the entries its group has not had, after those it takes over
/// if asked to, if there are any.
fn deliver_new(
    ctx: &mut Context,
    key: &[u8],
    name: &[u8],
    consumer: &[u8],
    wanted: &Read,
) -> std::result::Result<Option<Reply>, Error> {
    let now = ctx.now;
    let stream = with_group(ctx, key, name).map_err(in_read)?;
    let Some((log, group)) = stream.group_mut(name) else {
        return Err(no_group(key, name));
    };
    let new_consumer = group.touch(consumer, now);
    let mut entries = Vec::new();
    let mut claimed = Vec::new();

    if let Some(min_idle) = wanted.claim
        && let Some(cutoff) = now.checked_sub(min_idle)
    {
        let held = group.idle_since(cutoff, wanted.count, |id| log.get(id).is_some());

        for id in held {
            let (Some(fields), Some(pending)) = (log.get(id), group.pending().get(&id)) else {
                continue;
            };
            let idle = now.saturating_sub(pending.delivered_at);
            let before = pending.deliveries;
            entries.push(with_delivery(id, fields, idle, before));
            let deliveries = count_up(before);
            group.assign(id, consumer, now, deliveries);
            claimed.push(Claimed { id, deliveries });
        }
    }

    let left = wanted.count - claimed.len();
    let new: Vec<_> = log.after(group.last_delivered).take(left).collect();
    let ids: Vec<StreamId> = new.iter().map(|&(id, _)| id).collect();

    for (id, fields) in new {
        entries.push(match wanted.claim {
            Some(_) => with_delivery(id, fields, 0, 0),
            None => entry_reply(id, fields),
        });
    }

    for &id in &ids {
        if !wanted.no_ack {
            group.assign(id, consumer, now, 1);
        }

        log.advance(group, id);
    }

    if !entries.is_empty() {
        group.mark_active(consumer, now);
    }

    let position = (group.last_delivered, group.entries_read);

    if new_consumer {
        ctx.log.xgroup_create_consumer(key, name, consumer);
    }

    for Claimed { id, deliveries } in claimed {
        ctx.log.xclaim(key, name, consumer, id, now, deliveries);
    }

    if !ids.is_empty() {
        if !wanted.no_ack {
            for &id in &ids {
                ctx.log.xclaim(key, name, consumer, id, now, 1);
            }
        }

        ctx.log.xgroup_set_id(key, name, position.0, position.1);
    }

    Ok((!entries.is_empty()).then_some(Reply::Array(entries)))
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
    let stream = with_group(ctx, key, name).map_err(in_read)?;
    let Some((log, group)) = stream.group_mut(name) else {
        return Err(no_group(key, name));
    };
    let new_consumer = group.touch(consumer, now);
    let later = (Bound::Excluded(after), Bound::Unbounded);
    let ids: Vec<StreamId> = group.consumers()[consumer]
        .pending()
        .range(later)
        .map(|(&id, _)| id)
        .take(count)
        .collect();
    let mut entries = Vec::with_capacity(ids.len());
    let mut given = Vec::new();

    for id in ids {
        let Some(fields) = log.get(id) else {
            entries.push(Reply::Array(vec![id_reply(id), Reply::NullArray]));
            continue;
        };
        let deliveries = count_up(group.pending()[&id].deliveries);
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

/// A missing group as `XREADGROUP` tells of it.
fn in_read(error: Error) -> Error {
    match error {
        Error::Named(said) if said.starts_with("NOGROUP") => {
            Error::Named(format!("{said} in XREADGROUP with GROUP option"))
        }
        other => other,
    }
}
