use std::collections::VecDeque;

use super::table::ListCmd;
use super::{
    Context, Error, MultiPop, Result, block_timeout, bulks, parse_int, range, typed,
    typed_or_insert,
};
use crate::db::Bytes;
use crate::resp::Reply;

/// An end of a list.
#[derive(Debug, Clone, Copy)]
pub enum Side {
    /// The head.
    Left,
    /// The tail.
    Right,
}

impl Side {
    fn parse(arg: &[u8]) -> std::result::Result<Self, Error> {
        match arg.to_ascii_uppercase().as_slice() {
            b"LEFT" => Ok(Self::Left),
            b"RIGHT" => Ok(Self::Right),
            _ => Err(Error::Syntax),
        }
    }

    pub(super) fn name(self) -> &'static [u8] {
        match self {
            Self::Left => b"LEFT",
            Self::Right => b"RIGHT",
        }
    }

    fn of(command: ListCmd) -> Self {
        match command {
            ListCmd::Lpush | ListCmd::Lpushx | ListCmd::Lpop | ListCmd::Blpop => Self::Left,
            _ => Self::Right,
        }
    }

    fn push(self, list: &mut VecDeque<Bytes>, item: Bytes) {
        match self {
            Self::Left => list.push_front(item),
            Self::Right => list.push_back(item),
        }
    }

    fn pop(self, list: &mut VecDeque<Bytes>) -> Option<Bytes> {
        match self {
            Self::Left => list.pop_front(),
            Self::Right => list.pop_back(),
        }
    }
}

/// Moves one element between lists, or nil if there is none to move.
fn move_item(ctx: &mut Context, from: &Bytes, to: &Bytes, take: Side, put: Side) -> Result {
    if typed!(ctx, from, List).is_none() {
        return Ok(Reply::Null);
    }

    // Before anything is taken, so that a wrong type loses nothing.
    typed!(ctx, to, List);

    let Some(item) = typed!(ctx, from, List).and_then(|list| take.pop(list)) else {
        return Ok(Reply::Null);
    };

    put.push(typed_or_insert!(ctx, to, List), item.clone());
    // After the push, so that rotating a list of one keeps its expiry.
    ctx.remove_if_empty(from);
    ctx.log.lmove(from, to, take, put);
    Ok(Reply::Bulk(item))
}

/// Pops from the first key that has an element, or nil if none does.
fn pop_first(ctx: &mut Context, keys: &[Bytes], side: Side) -> Result {
    for key in keys {
        let Some(item) = typed!(ctx, key, List).and_then(|list| side.pop(list)) else {
            continue;
        };

        ctx.remove_if_empty(key);
        ctx.log.pop(side, key);
        return Ok(bulks([key, &item]));
    }

    Ok(Reply::NullArray)
}

/// Pops up to `count` elements from the first key that has any.
fn pop_many(ctx: &mut Context, wanted: MultiPop) -> Result {
    let side = if wanted.first {
        Side::Left
    } else {
        Side::Right
    };

    for key in wanted.keys {
        let Some(list) = typed!(ctx, key, List) else {
            continue;
        };
        let popped: Vec<Bytes> = std::iter::from_fn(|| side.pop(list))
            .take(wanted.count)
            .collect();

        if popped.is_empty() {
            continue;
        }

        ctx.remove_if_empty(key);
        ctx.log.pop_count(side, key, popped.len());
        return Ok(Reply::Array(vec![Reply::Bulk(key.clone()), bulks(&popped)]));
    }

    Ok(Reply::NullArray)
}

/// `LPOS key element [RANK r] [COUNT n] [MAXLEN len]`
fn position(ctx: &mut Context, key: &Bytes, item: &[u8], options: &[Bytes]) -> Result {
    let (mut rank, mut count, mut max) = (1, None, 0);

    for option in options.chunks(2) {
        let [name, value] = option else {
            return Err(Error::Syntax);
        };
        let value = parse_int(value)?;

        if name.eq_ignore_ascii_case(b"RANK") {
            if value == 0 || value == i64::MIN {
                return Err(Error::Other("ERR RANK can't be zero"));
            }

            rank = value;
        } else if name.eq_ignore_ascii_case(b"COUNT") {
            count = Some(
                usize::try_from(value).map_err(|_| Error::Other("ERR COUNT can't be negative"))?,
            );
        } else if name.eq_ignore_ascii_case(b"MAXLEN") {
            max =
                usize::try_from(value).map_err(|_| Error::Other("ERR MAXLEN can't be negative"))?;
        } else {
            return Err(Error::Syntax);
        }
    }

    let mut found = Vec::new();

    if let Some(list) = typed!(ctx, key, List) {
        let len = list.len();
        let looked = if max == 0 { len } else { max.min(len) };
        let wanted = match count {
            None => 1,
            Some(0) => usize::MAX,
            Some(n) => n,
        };
        let skip = rank.unsigned_abs() as usize - 1;
        found = (0..looked)
            // A negative rank searches from the tail.
            .map(|i| if rank > 0 { i } else { len - 1 - i })
            .filter(|&i| list[i] == item)
            .skip(skip)
            .take(wanted)
            .map(|i| Reply::Int(i as i64))
            .collect();
    }

    Ok(match count {
        Some(_) => Reply::Array(found),
        None => found.pop().unwrap_or(Reply::Null),
    })
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: ListCmd, args: &[Bytes]) -> Result {
    use ListCmd as C;

    match (command, args) {
        (C::Lpush | C::Rpush, [_, key, items @ ..]) => {
            let side = Side::of(command);
            let list = typed_or_insert!(ctx, key, List);

            for item in items {
                side.push(list, item.clone());
            }

            let len = list.len();
            ctx.record(args);
            Ok(Reply::Int(len as i64))
        }
        (C::Lpop | C::Rpop, [_, key, count @ ..]) if count.len() <= 1 => {
            let side = Side::of(command);

            let count = match count.first() {
                Some(c) => Some(
                    usize::try_from(parse_int(c)?)
                        .map_err(|_| Error::Other("ERR value is out of range"))?,
                ),
                None => None,
            };

            let Some(list) = typed!(ctx, key, List) else {
                return Ok(if count.is_some() {
                    Reply::NullArray
                } else {
                    Reply::Null
                });
            };

            let popped: Vec<Bytes> = std::iter::from_fn(|| side.pop(list))
                .take(count.unwrap_or(1))
                .collect();
            if !popped.is_empty() {
                ctx.remove_if_empty(key);
                ctx.record(args);
            }

            Ok(match count {
                Some(_) => bulks(&popped),
                None => popped.into_iter().next().map_or(Reply::Null, Reply::Bulk),
            })
        }
        (C::Lpushx | C::Rpushx, [_, key, items @ ..]) => {
            let side = Side::of(command);

            let Some(list) = typed!(ctx, key, List) else {
                return Ok(Reply::Int(0));
            };

            for item in items {
                side.push(list, item.clone());
            }

            let len = list.len();
            ctx.record(args);
            Ok(Reply::Int(len as i64))
        }
        (C::Linsert, [_, key, place, pivot, item]) => {
            let after = match place.to_ascii_uppercase().as_slice() {
                b"BEFORE" => 0,
                b"AFTER" => 1,
                _ => return Err(Error::Syntax),
            };

            let Some(list) = typed!(ctx, key, List) else {
                return Ok(Reply::Int(0));
            };

            let Some(at) = list.iter().position(|v| v == pivot) else {
                return Ok(Reply::Int(-1));
            };

            list.insert(at + after, item.clone());
            let len = list.len();
            ctx.record(args);
            Ok(Reply::Int(len as i64))
        }
        (C::Lmove, [_, from, to, take, put]) => {
            let (take, put) = (Side::parse(take)?, Side::parse(put)?);
            move_item(ctx, from, to, take, put)
        }
        (C::Rpoplpush, [_, from, to]) => move_item(ctx, from, to, Side::Right, Side::Left),
        (C::Blpop | C::Brpop, [_, keys @ .., _]) => {
            block_timeout(args)?;
            pop_first(ctx, keys, Side::of(command))
        }
        (C::Blmove, [_, from, to, take, put, _]) => {
            let (take, put) = (Side::parse(take)?, Side::parse(put)?);
            block_timeout(args)?;
            move_item(ctx, from, to, take, put)
        }
        (C::Brpoplpush, [_, from, to, _]) => {
            block_timeout(args)?;
            move_item(ctx, from, to, Side::Right, Side::Left)
        }
        (C::Lmpop, [_, rest @ ..]) => pop_many(ctx, MultiPop::parse(rest, ["LEFT", "RIGHT"])?),
        (C::Blmpop, [_, _, rest @ ..]) => {
            block_timeout(args)?;
            pop_many(ctx, MultiPop::parse(rest, ["LEFT", "RIGHT"])?)
        }
        (C::Lpos, [_, key, item, options @ ..]) => position(ctx, key, item, options),
        (C::Llen, [_, key]) => Ok(Reply::Int(
            typed!(ctx, key, List).map_or(0, |l| l.len() as i64),
        )),
        (C::Lindex, [_, key, index]) => {
            let index = parse_int(index)?;
            Ok(typed!(ctx, key, List)
                .and_then(|l| {
                    let i = if index < 0 {
                        index + l.len() as i64
                    } else {
                        index
                    };

                    l.get(usize::try_from(i).ok()?)
                })
                .map_or(Reply::Null, |v| Reply::Bulk(v.clone())))
        }
        (C::Lrange, [_, key, start, stop]) => {
            let (start, stop) = (parse_int(start)?, parse_int(stop)?);
            Ok(
                typed!(ctx, key, List).map_or(Reply::Array(Vec::new()), |l| {
                    let (skip, take) = range(start, stop, l.len());
                    bulks(l.iter().skip(skip).take(take))
                }),
            )
        }
        (C::Lset, [_, key, index, item]) => {
            let index = parse_int(index)?;

            let Some(list) = typed!(ctx, key, List) else {
                return Err(Error::Other("ERR no such key"));
            };

            let i = if index < 0 {
                index + list.len() as i64
            } else {
                index
            };

            let slot = usize::try_from(i).ok().and_then(|i| list.get_mut(i));
            *slot.ok_or(Error::Other("ERR index out of range"))? = item.clone();
            ctx.record(args);
            Ok(Reply::ok())
        }
        // A positive count removes from the head, a negative one from the tail,
        // and 0 removes all.
        (C::Lrem, [_, key, count, item]) => {
            let count = parse_int(count)?;

            let Some(list) = typed!(ctx, key, List) else {
                return Ok(Reply::Int(0));
            };

            let limit = match count {
                0 => usize::MAX,
                n => n.unsigned_abs() as usize,
            };

            let mut found: Vec<usize> = (0..list.len()).filter(|&i| list[i] == *item).collect();

            if count < 0 {
                found.reverse();
            }

            found.truncate(limit);
            found.sort_unstable();
            let mut next = found.iter().peekable();
            let mut at = 0;
            list.retain(|_| {
                let remove = next.next_if_eq(&&at).is_some();
                at += 1;
                !remove
            });

            if !found.is_empty() {
                ctx.remove_if_empty(key);
                ctx.record(args);
            }

            Ok(Reply::Int(found.len() as i64))
        }
        (C::Ltrim, [_, key, start, stop]) => {
            let (start, stop) = (parse_int(start)?, parse_int(stop)?);

            if let Some(list) = typed!(ctx, key, List) {
                let (skip, take) = range(start, stop, list.len());
                list.truncate(skip + take);
                list.drain(..skip);
                ctx.remove_if_empty(key);
                ctx.record(args);
            }

            Ok(Reply::ok())
        }
        _ => Err(Error::Arity),
    }
}
