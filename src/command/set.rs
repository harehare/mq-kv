use super::table::SetCmd;
use super::{Context, Error, Result, ScanArgs, bulks, parse_int, sample, typed, typed_or_insert};
use crate::collections::Set;
use crate::db::{Bytes, Value};
use crate::resp::Reply;

fn combine(ctx: &mut Context, command: SetCmd, keys: &[Bytes]) -> std::result::Result<Set, Error> {
    let mut result: Option<Set> = None;

    for key in keys {
        let set = typed!(ctx, key, Set);
        let has = |m: &[u8]| set.as_ref().is_some_and(|s| s.contains(m));

        match &mut result {
            None => result = Some(set.map(|s| Set::clone(s)).unwrap_or_default()),
            Some(r) => match command {
                SetCmd::Sinter | SetCmd::Sinterstore => *r = r.iter().filter(|m| has(m)).collect(),
                SetCmd::Sdiff | SetCmd::Sdiffstore => *r = r.iter().filter(|m| !has(m)).collect(),
                _ => r.extend(set.iter().flat_map(|s| s.iter())),
            },
        }
    }

    Ok(result.unwrap_or_default())
}

fn store(ctx: &mut Context, command: SetCmd, to: &Bytes, args: &[Bytes]) -> Result {
    let result = combine(ctx, command, &args[2..])?;
    let size = result.len();
    let existed = ctx.db.remove(to).is_some();

    if size > 0 {
        ctx.db.set(to, Value::Set(result), ctx.now);
    }

    if existed || size > 0 {
        ctx.record(args);
    }
    Ok(Reply::Int(size as i64))
}

fn move_member(ctx: &mut Context, from: &Bytes, to: &Bytes, args: &[Bytes]) -> Result {
    let member = &args[3];
    let found = typed!(ctx, from, Set).map(|s| s.contains(member));

    if found.is_none() {
        return Ok(Reply::Int(0));
    }

    // Before anything is taken, so that a wrong type loses nothing.
    typed!(ctx, to, Set);

    if found != Some(true) {
        return Ok(Reply::Int(0));
    }

    if from != to {
        if let Some(set) = typed!(ctx, from, Set) {
            set.remove(member);
        }

        typed_or_insert!(ctx, to, Set).insert(member);
        ctx.remove_if_empty(from);
        ctx.record(args);
    }

    Ok(Reply::Int(1))
}

/// `SPOP key [count]`. Which members go is random, so the log names them.
fn pop(ctx: &mut Context, key: &Bytes, count: &[Bytes]) -> Result {
    let wanted = match count {
        [] => None,
        [n] => Some(
            usize::try_from(parse_int(n)?)
                .map_err(|_| Error::Other("ERR value is out of range"))?,
        ),
        _ => return Err(Error::Syntax),
    };

    let start = ctx.db.rng.draw();
    let mut popped = Vec::new();

    if let Some(set) = typed!(ctx, key, Set) {
        let take = wanted.unwrap_or(1).min(set.len());

        if take > 0 {
            // O(n): a run from a random place.
            let skip = start as usize % set.len();
            // Twice over, to wrap around.
            let members = set.iter().chain(set.iter());
            popped = members.skip(skip).take(take).map(<[u8]>::to_vec).collect();

            for member in &popped {
                set.remove(member);
            }
        }
    }

    if !popped.is_empty() {
        ctx.log.srem(key, &popped);
        ctx.remove_if_empty(key);
    }

    Ok(match wanted {
        Some(_) => bulks(&popped),
        None => popped.pop().map_or(Reply::Null, Reply::Bulk),
    })
}

/// `SRANDMEMBER key [count]`
fn random_member(ctx: &mut Context, key: &Bytes, count: &[Bytes]) -> Result {
    let count = match count {
        [] => None,
        [n] => Some(parse_int(n)?),
        _ => return Err(Error::Syntax),
    };
    let seed = ctx.db.rng.draw();
    let set = typed!(ctx, key, Set);
    let members: Vec<&[u8]> = set.iter().flat_map(|s| s.iter()).collect();
    let picked = sample(members.len(), count.unwrap_or(1), seed)?;
    let picked = picked.into_iter().map(|i| members[i]);

    Ok(match count {
        Some(_) => bulks(picked),
        None => picked
            .into_iter()
            .next()
            .map_or(Reply::Null, |m| Reply::Bulk(m.to_vec())),
    })
}

/// `SINTERCARD numkeys key... [LIMIT n]`
fn intersection_size(ctx: &mut Context, numkeys: &[u8], rest: &[Bytes]) -> Result {
    let numkeys = usize::try_from(parse_int(numkeys)?)
        .ok()
        .filter(|&n| n > 0)
        .ok_or(Error::Other("ERR numkeys should be greater than 0"))?;

    if numkeys > rest.len() {
        return Err(Error::Other(
            "ERR Number of keys can't be greater than number of args",
        ));
    }

    let (keys, options) = rest.split_at(numkeys);
    let limit = match options {
        [] => 0,
        [word, n] if word.eq_ignore_ascii_case(b"LIMIT") => usize::try_from(parse_int(n)?)
            .map_err(|_| Error::Other("ERR LIMIT can't be negative"))?,
        _ => return Err(Error::Syntax),
    };
    let size = combine(ctx, SetCmd::Sinter, keys)?.len();
    let size = if limit > 0 { size.min(limit) } else { size };
    Ok(Reply::Int(size as i64))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: SetCmd, args: &[Bytes]) -> Result {
    use SetCmd as C;

    match (command, args) {
        (C::Sadd, [_, key, members @ ..]) => {
            let set = typed_or_insert!(ctx, key, Set);
            let added = members.iter().filter(|m| set.insert(m)).count();

            if added > 0 {
                ctx.record(args);
            }

            Ok(Reply::Int(added as i64))
        }
        (C::Srem, [_, key, members @ ..]) => {
            let removed = match typed!(ctx, key, Set) {
                Some(s) => members.iter().filter(|m| s.remove(m)).count(),
                None => 0,
            };

            if removed > 0 {
                ctx.remove_if_empty(key);
                ctx.record(args);
            }

            Ok(Reply::Int(removed as i64))
        }
        (C::Smembers, [_, key]) => {
            Ok(typed!(ctx, key, Set).map_or(Reply::Array(Vec::new()), |s| bulks(s.iter())))
        }
        (C::Sismember, [_, key, member]) => Ok(Reply::Int(
            typed!(ctx, key, Set)
                .is_some_and(|s| s.contains(member))
                .into(),
        )),
        (C::Scard, [_, key]) => Ok(Reply::Int(
            typed!(ctx, key, Set).map_or(0, |s| s.len() as i64),
        )),
        (C::Spop, [_, key, count @ ..]) => pop(ctx, key, count),
        (C::Sinter | C::Sunion | C::Sdiff, [_, keys @ ..]) => {
            Ok(bulks(combine(ctx, command, keys)?.iter()))
        }
        (C::Sinterstore | C::Sunionstore | C::Sdiffstore, [_, to, _, ..]) => {
            store(ctx, command, to, args)
        }
        (C::Srandmember, [_, key, count @ ..]) => random_member(ctx, key, count),
        (C::Sintercard, [_, numkeys, rest @ ..]) => intersection_size(ctx, numkeys, rest),
        (C::Smove, [_, from, to, _]) => move_member(ctx, from, to, args),
        (C::Smismember, [_, key, members @ ..]) => {
            let set = typed!(ctx, key, Set);
            let found = |m: &Bytes| set.as_ref().is_some_and(|s| s.contains(m));
            Ok(Reply::Array(
                members
                    .iter()
                    .map(|m| Reply::Int(found(m).into()))
                    .collect(),
            ))
        }
        (C::Sscan, [_, key, cursor, options @ ..]) => {
            let set = typed!(ctx, key, Set);
            Ok(
                ScanArgs::parse(cursor, options)?.run::<()>(|cursor, count, visit| {
                    set.map_or(0, |s| s.table().scan(cursor, count, visit))
                }),
            )
        }
        _ => Err(Error::Arity),
    }
}
