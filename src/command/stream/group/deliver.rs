//! `XREADGROUP`: giving a consumer new entries, or those it has again.

use std::ops::Bound;

use super::super::{Read, entries_reply, entry_reply, id_reply, parse_id};
use super::{no_group, with_group};
use crate::command::{Context, Error, Result};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{StreamId, count_up};

/// `XREADGROUP GROUP group consumer [COUNT n] [BLOCK ms] [NOACK] STREAMS key...
/// id...`, where the ID `>` asks for new entries, and any other for those the
/// consumer already has.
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
    let later = (Bound::Excluded(after), Bound::Unbounded);
    let ids: Vec<StreamId> = group.consumers()[consumer]
        .pending()
        .range(later)
        .copied()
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
