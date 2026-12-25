//! `XCLAIM` and `XAUTOCLAIM`: taking over what another consumer was given.

use super::super::{
    End, INVALID_ID, at_least_zero, entry_reply, id_reply, ids_reply, parse_bound, parse_id,
};
use super::{no_group, with_group};
use crate::command::{Context, Error, Result, parse_int};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{StreamId, count_up};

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
pub(in crate::command::stream) fn claim(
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
        return Err(INVALID_ID);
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
        let deliveries = options.deliveries.unwrap_or_else(|| {
            if options.just_ids {
                before
            } else {
                count_up(before)
            }
        });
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
pub(in crate::command::stream) fn auto_claim(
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

        let deliveries = if just_ids {
            pending.deliveries
        } else {
            count_up(pending.deliveries)
        };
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
