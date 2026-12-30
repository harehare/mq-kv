use super::table::ListCmd;
use super::{
    Blocks, Context, Error, MultiPop, Result, block_timeout, bulks, parse_int, range, typed,
    typed_or_insert,
};
use crate::db::Bytes;
pub use crate::list::Side;
use crate::resp::Reply;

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
}

/// Moves one element between lists, or nil if there is none to move.
fn move_item(ctx: &mut Context, from: &Bytes, to: &Bytes, take: Side, put: Side) -> Result {
    if typed!(ctx, from, List).is_none() {
        return Ok(Reply::Null);
    }

    // Before anything is taken, so that a wrong type loses nothing.
    typed!(ctx, to, List);

    let Some(item) = typed!(ctx, from, List).and_then(|list| list.pop(take)) else {
        return Ok(Reply::Null);
    };

    typed_or_insert!(ctx, to, List).push(put, &item);
    // After the push, so that rotating a list of one keeps its expiry.
    ctx.remove_if_empty(from);
    ctx.log.lmove(from, to, take, put);
    Ok(Reply::Bulk(item))
}

/// Pops from the first key that has an element, or nil if none does.
fn pop_first(ctx: &mut Context, keys: &[Bytes], side: Side) -> Result {
    for key in keys {
        let Some(item) = typed!(ctx, key, List).and_then(|list| list.pop(side)) else {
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
        let popped: Vec<Bytes> = std::iter::from_fn(|| list.pop(side))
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
        // One that is no number is told of as a negative one is.
        let size = |error| {
            parse_int(value)
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or(Error::Other(error))
        };

        if name.eq_ignore_ascii_case(b"RANK") {
            rank = parse_int(value)?;

            if rank == 0 {
                return Err(Error::Other(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the \
                     second ... or use negative to start from the end of the list",
                ));
            }

            if rank == i64::MIN {
                return Err(Error::Other(
                    "ERR value is out of range, value must between -9223372036854775807 and \
                     9223372036854775807",
                ));
            }
        } else if name.eq_ignore_ascii_case(b"COUNT") {
            count = Some(size("ERR COUNT can't be negative")?);
        } else if name.eq_ignore_ascii_case(b"MAXLEN") {
            max = size("ERR MAXLEN can't be negative")?;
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
        let mut ends = list.iter();
        found = (0..looked)
            // A negative rank searches from the tail.
            .filter_map(|i| {
                Some(if rank > 0 {
                    (i, ends.next()?)
                } else {
                    (len - 1 - i, ends.next_back()?)
                })
            })
            .filter(|&(_, held)| held == item)
            .skip(skip)
            .take(wanted)
            .map(|(i, _)| Reply::count(i))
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
            push(ctx, args, key, items, Side::of(command))
        }
        (C::Lpop | C::Rpop, [_, key, count @ ..]) if count.len() <= 1 => {
            pop(ctx, args, key, count.first(), Side::of(command))
        }
        (C::Lpushx | C::Rpushx, [_, key, items @ ..]) => {
            push_existing(ctx, args, key, items, Side::of(command))
        }
        (C::Linsert, [_, key, place, pivot, item]) => insert(ctx, args, key, place, pivot, item),
        (C::Lmove, [_, from, to, take, put]) => {
            let (take, put) = (Side::parse(take)?, Side::parse(put)?);
            move_item(ctx, from, to, take, put)
        }
        (C::Rpoplpush, [_, from, to]) => move_item(ctx, from, to, Side::Right, Side::Left),
        (C::Blpop | C::Brpop, [_, keys @ .., _]) => {
            block_timeout(Blocks::Last, args)?;
            pop_first(ctx, keys, Side::of(command))
        }
        (C::Blmove, [_, from, to, take, put, _]) => {
            let (take, put) = (Side::parse(take)?, Side::parse(put)?);
            block_timeout(Blocks::Last, args)?;
            move_item(ctx, from, to, take, put)
        }
        (C::Brpoplpush, [_, from, to, _]) => {
            block_timeout(Blocks::Last, args)?;
            move_item(ctx, from, to, Side::Right, Side::Left)
        }
        (C::Lmpop, [_, rest @ ..]) => pop_many(ctx, MultiPop::parse(rest, ["LEFT", "RIGHT"])?),
        (C::Blmpop, [_, _, rest @ ..]) => {
            block_timeout(Blocks::First, args)?;
            pop_many(ctx, MultiPop::parse(rest, ["LEFT", "RIGHT"])?)
        }
        (C::Lpos, [_, key, item, options @ ..]) => position(ctx, key, item, options),
        (C::Llen, [_, key]) => Ok(Reply::count(typed!(ctx, key, List).map_or(0, |l| l.len()))),
        (C::Lindex, [_, key, index]) => item_at(ctx, key, index),
        (C::Lrange, [_, key, start, stop]) => slice(ctx, key, start, stop),
        (C::Lset, [_, key, index, item]) => set_at(ctx, args, key, index, item),
        (C::Lrem, [_, key, count, item]) => remove(ctx, args, key, count, item),
        (C::Ltrim, [_, key, start, stop]) => trim(ctx, args, key, start, stop),
        _ => Err(Error::Arity),
    }
}

fn push(ctx: &mut Context, args: &[Bytes], key: &Bytes, items: &[Bytes], side: Side) -> Result {
    let list = typed_or_insert!(ctx, key, List);

    for item in items {
        list.push(side, item);
    }

    let len = list.len();
    ctx.record(args);
    Ok(Reply::count(len))
}

fn pop(
    ctx: &mut Context,
    args: &[Bytes],
    key: &Bytes,
    count: Option<&Bytes>,
    side: Side,
) -> Result {
    let count = match count {
        Some(c) => Some(
            parse_int(c)
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or(Error::Other("ERR value is out of range, must be positive"))?,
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

    let popped: Vec<Bytes> = std::iter::from_fn(|| list.pop(side))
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

/// Adds only to a list there is.
fn push_existing(
    ctx: &mut Context,
    args: &[Bytes],
    key: &Bytes,
    items: &[Bytes],
    side: Side,
) -> Result {
    let Some(list) = typed!(ctx, key, List) else {
        return Ok(Reply::Int(0));
    };

    for item in items {
        list.push(side, item);
    }

    let len = list.len();
    ctx.record(args);
    Ok(Reply::count(len))
}

fn insert(
    ctx: &mut Context,
    args: &[Bytes],
    key: &Bytes,
    place: &[u8],
    pivot: &Bytes,
    item: &Bytes,
) -> Result {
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

    list.insert(at + after, item);
    let len = list.len();
    ctx.record(args);
    Ok(Reply::count(len))
}

fn item_at(ctx: &mut Context, key: &Bytes, index: &[u8]) -> Result {
    // Without a list, the index is not looked at.
    let Some(list) = typed!(ctx, key, List) else {
        return Ok(Reply::Null);
    };
    let index = parse_int(index)?;
    let index = if index < 0 {
        index + list.len() as i64
    } else {
        index
    };
    let item = usize::try_from(index).ok().and_then(|i| list.get(i));
    Ok(item.map_or(Reply::Null, |v| Reply::Bulk(v.to_vec())))
}

fn slice(ctx: &mut Context, key: &Bytes, start: &[u8], stop: &[u8]) -> Result {
    let (start, stop) = (parse_int(start)?, parse_int(stop)?);
    Ok(
        typed!(ctx, key, List).map_or(Reply::Array(Vec::new()), |l| {
            let (skip, take) = range(start, stop, l.len());
            let mut items = Vec::with_capacity(take);
            items.extend(l.range(skip, take).map(|item| Reply::Bulk(item.to_vec())));
            Reply::Array(items)
        }),
    )
}

fn set_at(ctx: &mut Context, args: &[Bytes], key: &Bytes, index: &[u8], item: &Bytes) -> Result {
    let Some(list) = typed!(ctx, key, List) else {
        return Err(Error::Other("ERR no such key"));
    };
    let index = parse_int(index)?;

    let i = if index < 0 {
        index + list.len() as i64
    } else {
        index
    };

    if !usize::try_from(i).is_ok_and(|i| list.set(i, item)) {
        return Err(Error::Other("ERR index out of range"));
    }

    ctx.record(args);
    Ok(Reply::ok())
}

/// A positive count removes from the head, a negative one from the tail, and 0
/// removes all.
fn remove(ctx: &mut Context, args: &[Bytes], key: &Bytes, count: &[u8], item: &Bytes) -> Result {
    let count = parse_int(count)?;

    // Has no positive counterpart. An older log may hold it.
    if count == i64::MIN && !ctx.is_replaying() {
        return Err(Error::Other(
            "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807",
        ));
    }

    let Some(list) = typed!(ctx, key, List) else {
        return Ok(Reply::Int(0));
    };

    let limit = match count {
        0 => usize::MAX,
        n => n.unsigned_abs() as usize,
    };

    let mut found: Vec<usize> = list
        .iter()
        .enumerate()
        .filter_map(|(i, held)| (held == item).then_some(i))
        .collect();

    if count < 0 {
        found.reverse();
    }

    found.truncate(limit);
    found.sort_unstable();

    if !found.is_empty() {
        let mut next = found.iter().peekable();
        let kept = list.iter().enumerate();
        let kept = kept.filter(|(i, _)| next.next_if_eq(&i).is_none());
        *list = kept.map(|(_, held)| held).collect();
        ctx.remove_if_empty(key);
        ctx.record(args);
    }

    Ok(Reply::count(found.len()))
}

fn trim(ctx: &mut Context, args: &[Bytes], key: &Bytes, start: &[u8], stop: &[u8]) -> Result {
    let (start, stop) = (parse_int(start)?, parse_int(stop)?);

    if let Some(list) = typed!(ctx, key, List) {
        let (skip, take) = range(start, stop, list.len());
        list.trim(skip, take);
        ctx.remove_if_empty(key);
        ctx.record(args);
    }

    Ok(Reply::ok())
}
