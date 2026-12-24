use super::table::ZSetCmd;
use super::{
    Context, Error, Result, block_timeout, parse_float, parse_int, range, scan_reply, typed,
    typed_or_insert,
};
use std::ops::Bound;

use crate::db::{Bytes, End, SortedSet};
use crate::resp::Reply;

/// Spells a score as Valkey does.
fn format_score(score: f64) -> String {
    if !score.is_finite() {
        return score.to_string();
    }

    if score.fract() == 0.0 && score.abs() <= (i64::MAX / 2) as f64 {
        return (score as i64).to_string();
    }

    let scientific = format!("{:e}", score.abs());

    let Some((mantissa, exponent)) = scientific.split_once('e') else {
        return scientific;
    };

    let exponent: i32 = exponent.parse().unwrap_or(0);
    let digits = mantissa.replace('.', "");
    let n = digits.len() as i32;
    // Power of ten of the last digit.
    let k = exponent - (n - 1);

    let sign = if score < 0.0 { "-" } else { "" };

    let body = if k >= 0 && exponent.abs() < n + 7 {
        digits + &"0".repeat(k as usize)
    } else if k < 0 && (k > -7 || exponent.abs() < 4) {
        match n + k {
            point if point <= 0 => format!("0.{}{digits}", "0".repeat(-point as usize)),
            point => {
                let (whole, fraction) = digits.split_at(point as usize);
                format!("{whole}.{fraction}")
            }
        }
    } else {
        format!("{mantissa}e{exponent:+}")
    };

    format!("{sign}{body}")
}

fn score_reply(score: f64) -> Reply {
    Reply::Bulk(format_score(score).into_bytes())
}

/// A score limit: `1.5`, `(1.5`, `-inf` or `+inf`.
fn bound(arg: &[u8]) -> std::result::Result<Bound<f64>, Error> {
    let invalid = |_| Error::Other("ERR min or max is not a float");
    Ok(match arg.strip_prefix(b"(") {
        Some(rest) => Bound::Excluded(parse_float(rest).map_err(invalid)?),
        None => Bound::Included(parse_float(arg).map_err(invalid)?),
    })
}

fn member_reply(items: &mut Vec<Reply>, member: &[u8], score: f64, with_scores: bool) {
    items.push(Reply::Bulk(member.to_vec()));

    if with_scores {
        items.push(score_reply(score));
    }
}

/// `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]`
fn by_score(ctx: &mut Context, key: &[u8], min: &[u8], max: &[u8], options: &[Bytes]) -> Result {
    let (min, max) = (bound(min)?, bound(max)?);
    let (mut with_scores, mut offset, mut count) = (false, 0, -1);
    let mut options = options.iter();

    while let Some(option) = options.next() {
        if option.eq_ignore_ascii_case(b"WITHSCORES") {
            with_scores = true;
        } else if option.eq_ignore_ascii_case(b"LIMIT") {
            offset = parse_int(options.next().ok_or(Error::Syntax)?)?;
            count = parse_int(options.next().ok_or(Error::Syntax)?)?;
        } else {
            return Err(Error::Syntax);
        }
    }

    let mut items = Vec::new();

    if let Some(set) = typed!(ctx, key, ZSet)
        && let Ok(offset) = usize::try_from(offset)
    {
        let count = usize::try_from(count).unwrap_or(usize::MAX);

        for (member, score) in set.by_score(min, max).skip(offset).take(count) {
            member_reply(&mut items, member, score, with_scores);
        }
    }
    Ok(Reply::Array(items))
}

/// `ZPOPMIN key [count]`, logged as the removal it amounts to.
fn pop(ctx: &mut Context, key: &Bytes, count: &[Bytes], end: End) -> Result {
    let count = match count {
        [] => 1,
        [n] => usize::try_from(parse_int(n)?)
            .map_err(|_| Error::Other("ERR value is out of range, must be positive"))?,
        _ => return Err(Error::Syntax),
    };

    let popped = typed!(ctx, key, ZSet).map_or(Vec::new(), |z: &mut SortedSet| z.pop(count, end));
    let mut items = Vec::new();

    for (member, score) in &popped {
        member_reply(&mut items, member, *score, true);
    }

    if !popped.is_empty() {
        ctx.log
            .zrem(key, popped.into_iter().map(|(member, _)| member));
        ctx.remove_if_empty(key);
    }

    Ok(Reply::Array(items))
}

/// Pops from the first key that has a member, or nil if none does.
fn pop_first(ctx: &mut Context, keys: &[Bytes], end: End) -> Result {
    for key in keys {
        let popped = typed!(ctx, key, ZSet).and_then(|z: &mut SortedSet| z.pop(1, end).pop());

        let Some((member, score)) = popped else {
            continue;
        };

        let mut items = vec![Reply::Bulk(key.clone())];
        member_reply(&mut items, &member, score, true);
        ctx.log.zrem(key, [member]);
        ctx.remove_if_empty(key);
        return Ok(Reply::Array(items));
    }

    Ok(Reply::NullArray)
}

fn remove_members(ctx: &mut Context, key: &Bytes, gone: Vec<Bytes>, args: &[Bytes]) -> Result {
    let removed = gone.len();

    if removed > 0 {
        if let Some(set) = typed!(ctx, key, ZSet) {
            for member in &gone {
                set.remove(member);
            }
        }

        ctx.remove_if_empty(key);
        ctx.record(args);
    }

    Ok(Reply::Int(removed as i64))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: ZSetCmd, args: &[Bytes]) -> Result {
    use ZSetCmd as C;

    match (command, args) {
        (C::Zadd, [_, key, pairs @ ..]) if pairs.len() % 2 == 0 => {
            // Check every score before changing anything.
            let scores = pairs
                .chunks(2)
                .map(|p| parse_float(&p[0]))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let set = typed_or_insert!(ctx, key, ZSet);
            let added = pairs
                .chunks(2)
                .zip(scores)
                .filter(|(p, score)| set.insert(p[1].clone(), *score))
                .count();
            ctx.record(args);
            Ok(Reply::Int(added as i64))
        }
        (C::Zrem, [_, key, members @ ..]) => {
            let removed = match typed!(ctx, key, ZSet) {
                Some(z) => members.iter().filter(|m| z.remove(m)).count(),
                None => 0,
            };

            if removed > 0 {
                ctx.remove_if_empty(key);
                ctx.record(args);
            }

            Ok(Reply::Int(removed as i64))
        }
        (C::Zscore, [_, key, member]) => Ok(typed!(ctx, key, ZSet)
            .and_then(|z| z.score(member))
            .map_or(Reply::Null, score_reply)),
        (C::Zcard, [_, key]) => Ok(Reply::Int(
            typed!(ctx, key, ZSet).map_or(0, |z| z.len() as i64),
        )),
        // O(n): a skiplist with spans would make this O(log n).
        (C::Zrank, [_, key, member]) => Ok(typed!(ctx, key, ZSet)
            .and_then(|z| z.iter().position(|(m, _)| m == member))
            .map_or(Reply::Null, |i| Reply::Int(i as i64))),
        (C::Zrange, [_, key, start, stop, option @ ..]) if option.len() <= 1 => {
            let with_scores = match option.first() {
                Some(o) if o.eq_ignore_ascii_case(b"WITHSCORES") => true,
                Some(_) => return Err(Error::Syntax),
                None => false,
            };

            let (start, stop) = (parse_int(start)?, parse_int(stop)?);
            Ok(
                typed!(ctx, key, ZSet).map_or(Reply::Array(Vec::new()), |z| {
                    let (skip, take) = range(start, stop, z.len());
                    let mut items = Vec::new();

                    for (member, score) in z.iter().skip(skip).take(take) {
                        items.push(Reply::Bulk(member.clone()));

                        if with_scores {
                            items.push(score_reply(score));
                        }
                    }

                    Reply::Array(items)
                }),
            )
        }
        (C::Zrevrange, [_, key, start, stop, option @ ..]) if option.len() <= 1 => {
            let with_scores = match option.first() {
                Some(o) if o.eq_ignore_ascii_case(b"WITHSCORES") => true,
                Some(_) => return Err(Error::Syntax),
                None => false,
            };

            let (start, stop) = (parse_int(start)?, parse_int(stop)?);
            let mut items = Vec::new();

            if let Some(z) = typed!(ctx, key, ZSet) {
                let (skip, take) = range(start, stop, z.len());

                for (member, score) in z.iter().rev().skip(skip).take(take) {
                    member_reply(&mut items, member, score, with_scores);
                }
            }

            Ok(Reply::Array(items))
        }
        (C::Zrevrank, [_, key, member]) => Ok(typed!(ctx, key, ZSet)
            .and_then(|z| z.iter().rev().position(|(m, _)| m == member))
            .map_or(Reply::Null, |i| Reply::Int(i as i64))),
        (C::Zremrangebyrank, [_, key, start, stop]) => {
            let (start, stop) = (parse_int(start)?, parse_int(stop)?);
            let gone = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| {
                let (skip, take) = range(start, stop, z.len());
                let members = z.iter().skip(skip).take(take);
                members.map(|(m, _)| m.clone()).collect()
            });
            remove_members(ctx, key, gone, args)
        }
        (C::Zremrangebyscore, [_, key, min, max]) => {
            let (min, max) = (bound(min)?, bound(max)?);
            let gone = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| {
                z.by_score(min, max).map(|(m, _)| m.clone()).collect()
            });
            remove_members(ctx, key, gone, args)
        }
        (C::Bzpopmin, [_, keys @ .., _]) => {
            block_timeout(args)?;
            pop_first(ctx, keys, End::Lowest)
        }
        (C::Bzpopmax, [_, keys @ .., _]) => {
            block_timeout(args)?;
            pop_first(ctx, keys, End::Highest)
        }
        (C::Zincrby, [_, key, by, member]) => {
            let by = parse_float(by)?;
            let current = typed!(ctx, key, ZSet).and_then(|z| z.score(member));
            let next = current.unwrap_or(0.0) + by;

            if next.is_nan() {
                return Err(Error::Other("ERR resulting score is not a number (NaN)"));
            }

            typed_or_insert!(ctx, key, ZSet).insert(member.clone(), next);
            ctx.record(args);
            Ok(score_reply(next))
        }
        (C::Zmscore, [_, key, members @ ..]) => {
            let set = typed!(ctx, key, ZSet);
            Ok(Reply::Array(
                members
                    .iter()
                    .map(|m| {
                        set.as_ref()
                            .and_then(|z| z.score(m))
                            .map_or(Reply::Null, score_reply)
                    })
                    .collect(),
            ))
        }
        (C::Zcount, [_, key, min, max]) => {
            let (min, max) = (bound(min)?, bound(max)?);
            let count = typed!(ctx, key, ZSet).map_or(0, |z| z.by_score(min, max).count());
            Ok(Reply::Int(count as i64))
        }
        (C::Zrangebyscore, [_, key, min, max, options @ ..]) => {
            by_score(ctx, key, min, max, options)
        }
        (C::Zpopmin, [_, key, count @ ..]) => pop(ctx, key, count, End::Lowest),
        (C::Zpopmax, [_, key, count @ ..]) => pop(ctx, key, count, End::Highest),
        (C::Zscan, [_, key, cursor, options @ ..]) => {
            let set = typed!(ctx, key, ZSet);
            let items = set.iter().flat_map(|z| z.iter());
            scan_reply(
                cursor,
                options,
                items.map(|(m, s)| (m, Some(format_score(s).into_bytes()))),
            )
        }
        _ => Err(Error::Arity),
    }
}
