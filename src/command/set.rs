use super::table::SetCmd;
use super::{
    Context, Error, Pick, ReplySize, Result, ScanArgs, bulks, last_value, parse_int, sample, typed,
    typed_or_insert,
};
use crate::collections::{Member, Set};
use crate::db::{Bytes, Value};
use crate::eviction::Rng;
use crate::resp::Reply;

/// The sets in `keys`, where a missing one is `None`.
fn sets<'a>(
    ctx: &'a mut Context,
    keys: &[Bytes],
) -> std::result::Result<Vec<Option<&'a Set>>, Error> {
    // Each is looked up first, to expire it and to check its type, and then
    // all can be borrowed together.
    for key in keys {
        typed!(ctx, key, Set);
    }

    let ctx: &'a Context = ctx;
    Ok(keys
        .iter()
        .map(|key| match ctx.db.value(key) {
            Some(Value::Set(set)) => Some(set),
            _ => None,
        })
        .collect())
}

/// The members of every one of `sets`, or of the first and none of the others
/// for `SDIFF`, without copying any set.
fn picked<'a>(
    command: SetCmd,
    sets: Vec<Option<&'a Set>>,
) -> Box<dyn Iterator<Item = Member<'a>> + 'a> {
    if matches!(command, SetCmd::Sdiff | SetCmd::Sdiffstore) {
        let mut sets = sets.into_iter();
        let from = sets.next().flatten();
        let others: Vec<&Set> = sets.flatten().collect();
        return Box::new(
            from.into_iter()
                .flat_map(move |from| Set::difference(from, others.clone())),
        );
    }

    // One missing set leaves nothing in common.
    match sets.into_iter().collect::<Option<Vec<_>>>() {
        Some(all) => Box::new(Set::intersection(all)),
        None => Box::new(std::iter::empty()),
    }
}

/// What `command` makes of the sets in `keys`, as a set of its own.
fn combine(ctx: &mut Context, command: SetCmd, keys: &[Bytes]) -> std::result::Result<Set, Error> {
    let sets = sets(ctx, keys)?;

    Ok(match command {
        SetCmd::Sunion | SetCmd::Sunionstore => {
            Set::union(&sets.into_iter().flatten().collect::<Vec<_>>())
        }
        _ => picked(command, sets).collect(),
    })
}

fn store(ctx: &mut Context, command: SetCmd, to: &Bytes, args: &[Bytes]) -> Result {
    let result = combine(ctx, command, &args[2..])?;
    let size = result.len();
    let stored = (size > 0).then(|| Value::Set(result));
    let existed = ctx.db.store(to, stored, ctx.now);

    if existed || size > 0 {
        ctx.record(args);
    }
    Ok(Reply::count(size))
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

        let added = typed_or_insert!(ctx, to, Set).insert(member);
        ctx.remove_if_empty(from);

        match added {
            true => ctx.record(args),
            // The destination had it, so only the source has changed.
            false => ctx.record(&[b"SREM".to_vec(), from.clone(), member.clone()]),
        }
    }

    Ok(Reply::Int(1))
}

/// `SPOP key [count]`. Which members go is random, so the log names them.
fn pop(ctx: &mut Context, key: &Bytes, count: &[Bytes]) -> Result {
    let wanted = match count {
        [] => None,
        [n] => Some(
            usize::try_from(parse_int(n)?)
                .map_err(|_| Error::Other("ERR value is out of range, must be positive"))?,
        ),
        _ => return Err(Error::Syntax),
    };

    let seed = ctx.db.rng.draw();
    let mut popped = Vec::new();

    if let Some(set) = typed!(ctx, key, Set) {
        let take = wanted.unwrap_or(1).min(set.len());

        if take > 0 {
            let mut rng = Rng::seeded(seed);

            // One at a time, so that they are different.
            while popped.len() < take {
                let Some(member) = set.random(rng.draw()).map(|m| m.to_vec()) else {
                    break;
                };

                set.remove(&member);
                popped.push(member);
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
    let pick = match count {
        [] => Pick::One,
        [n] => Pick::parse(Some(n))?,
        _ => return Err(Error::Syntax),
    };
    let seed = ctx.db.rng.draw();
    let picked = match typed!(ctx, key, Set) {
        Some(set) => sample(
            set.len(),
            pick,
            seed,
            |r| set.random(r),
            // Owned, as the digits of an integer are spelled when read.
            |m| m.to_vec(),
            || set.iter(),
        ),
        None => Vec::new(),
    };

    Ok(match pick {
        Pick::One => picked
            .first()
            .map_or(Reply::Null, |m| Reply::Bulk(m.to_vec())),
        Pick::Distinct(_) | Pick::Repeating(_) => {
            let members = picked.iter().map(|m| Reply::Bulk(m.to_vec()));
            Reply::Array(ReplySize::default().gather(members)?)
        }
    })
}

/// `SINTERCARD numkeys key... [LIMIT n]`
fn intersection_size(ctx: &mut Context, numkeys: &[u8], rest: &[Bytes]) -> Result {
    let numkeys = parse_int(numkeys)
        .ok()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
        .ok_or(Error::Other("ERR numkeys should be greater than 0"))?;

    if numkeys > rest.len() {
        return Err(Error::Other(
            "ERR Number of keys can't be greater than number of args",
        ));
    }

    let (keys, options) = rest.split_at(numkeys);
    let limit = last_value(options, b"LIMIT")?
        .map(|n| {
            parse_int(n)
                .ok()
                .and_then(|n| usize::try_from(n).ok())
                .ok_or(Error::Other("ERR LIMIT can't be negative"))
        })
        .transpose()?
        .unwrap_or(0);
    // Stops counting at the limit.
    let limit = if limit > 0 { limit } else { usize::MAX };
    let size = picked(SetCmd::Sinter, sets(ctx, keys)?).take(limit).count();
    Ok(Reply::count(size))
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

            Ok(Reply::count(added))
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

            Ok(Reply::count(removed))
        }
        (C::Smembers, [_, key]) => {
            Ok(typed!(ctx, key, Set).map_or(Reply::Array(Vec::new()), |s| bulks(s.iter())))
        }
        (C::Sismember, [_, key, member, options @ ..]) => {
            // With `XX`, a missing set is told from one without the member.
            let absent = match options {
                [] => 0,
                [word] if word.eq_ignore_ascii_case(b"XX") => -1,
                _ => return Err(Error::Syntax),
            };
            let held = typed!(ctx, key, Set).map(|s| s.contains(member));
            Ok(Reply::Int(held.map_or(absent, i64::from)))
        }
        (C::Scard, [_, key]) => Ok(Reply::count(typed!(ctx, key, Set).map_or(0, |s| s.len()))),
        (C::Spop, [_, key, count @ ..]) => pop(ctx, key, count),
        (C::Sunion, [_, keys @ ..]) => Ok(bulks(combine(ctx, command, keys)?.iter())),
        (C::Sinter | C::Sdiff, [_, keys @ ..]) => Ok(bulks(picked(command, sets(ctx, keys)?))),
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
            let options = ScanArgs::wanted(options, set.is_some());
            Ok(ScanArgs::parse(cursor, options)?
                .run::<()>(|cursor, count, visit| set.map_or(0, |s| s.scan(cursor, count, visit))))
        }
        _ => Err(Error::Arity),
    }
}
