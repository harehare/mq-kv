use super::table::ZSetCmd;
use super::{
    Blocks, Context, Error, MultiPop, Pick, ReplySize, Result, ScanArgs, block_timeout, last_value,
    parse_float, parse_int, range, sample, scan_page, typed, typed_or_insert,
};
use std::collections::HashMap;
use std::ops::Bound;

use crate::collections::{SMALL, SortedSet};
use crate::db::{Bytes, End, Value};
use crate::resp::Reply;

mod combine;
mod range;

use combine::{Combine, combined, intersection_size, store};
use range::{by_lex, by_score, if_there, ranged, select, store_range};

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

/// The option of `ZRANK` and `ZREVRANK`.
fn with_score(option: &[Bytes]) -> std::result::Result<bool, Error> {
    match option.first() {
        None => Ok(false),
        Some(word) if word.eq_ignore_ascii_case(b"WITHSCORE") => Ok(true),
        Some(_) => Err(Error::Syntax),
    }
}

fn rank_reply(found: Option<(usize, f64)>, with_score: bool) -> Reply {
    match (found, with_score) {
        (None, false) => Reply::Null,
        (None, true) => Reply::NullArray,
        (Some((rank, _)), false) => Reply::count(rank),
        (Some((rank, score)), true) => Reply::Array(vec![
            Reply::count(rank),
            Reply::Double(format_score(score).into_bytes()),
        ]),
    }
}

/// A score limit: `1.5`, `(1.5`, `-inf` or `+inf`.
fn bound(arg: &[u8]) -> std::result::Result<Bound<f64>, Error> {
    let invalid = |_| Error::Other("ERR min or max is not a float");
    Ok(match arg.strip_prefix(b"(") {
        Some(rest) => Bound::Excluded(parse_float(rest).map_err(invalid)?),
        None => Bound::Included(parse_float(arg).map_err(invalid)?),
    })
}

/// Takes the member as owned where the caller has it so, to copy it once only.
fn member_reply(items: &mut Vec<Reply>, member: impl Into<Bytes>, score: f64, with_scores: bool) {
    items.push(Reply::Bulk(member.into()));

    if with_scores {
        items.push(score_reply(score));
    }
}

/// The options before the pairs of `ZADD`.
#[derive(Default)]
struct AddOptions {
    missing: bool,
    present: bool,
    greater: bool,
    less: bool,
    changed: bool,
    increment: bool,
}

impl AddOptions {
    /// Returns the options and the arguments after them.
    fn parse(mut args: &[Bytes]) -> std::result::Result<(Self, &[Bytes]), Error> {
        let mut options = Self::default();

        while let [first, rest @ ..] = args {
            match first.to_ascii_uppercase().as_slice() {
                b"NX" => options.missing = true,
                b"XX" => options.present = true,
                b"GT" => options.greater = true,
                b"LT" => options.less = true,
                b"CH" => options.changed = true,
                b"INCR" => options.increment = true,
                _ => break,
            }

            args = rest;
        }

        if args.is_empty() || !args.len().is_multiple_of(2) {
            return Err(Error::Syntax);
        }

        if options.missing && options.present {
            return Err(Error::Other(
                "ERR XX and NX options at the same time are not compatible",
            ));
        }

        let exclusive = [options.greater, options.less, options.missing];

        if exclusive.iter().filter(|&&set| set).count() > 1 {
            return Err(Error::Other(
                "ERR GT, LT, and/or NX options at the same time are not compatible",
            ));
        }

        if options.increment && args.len() > 2 {
            return Err(Error::Other(
                "ERR INCR option supports a single increment-element pair",
            ));
        }

        Ok((options, args))
    }

    /// The score to store, or `None` to leave the member alone.
    fn next(&self, old: Option<f64>, given: f64) -> std::result::Result<Option<f64>, Error> {
        let next = match old {
            Some(old) if self.increment => old + given,
            _ => given,
        };

        if next.is_nan() {
            return Err(Error::Other("ERR resulting score is not a number (NaN)"));
        }

        let refused = match old {
            None => self.present,
            Some(old) => {
                self.missing || (self.greater && next <= old) || (self.less && next >= old)
            }
        };

        Ok((!refused).then_some(next))
    }
}

/// `ZADD key [NX|XX] [GT|LT] [CH] [INCR] score member ...`
fn add(ctx: &mut Context, args: &[Bytes], key: &Bytes, rest: &[Bytes]) -> Result {
    let (options, pairs) = AddOptions::parse(rest)?;
    // Check every score before changing anything.
    let scores = pairs
        .chunks(2)
        .map(|p| parse_float(&p[0]))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    // Read first, so that `XX` creates no key.
    typed!(ctx, key, ZSet);

    let (mut added, mut updated) = (0, 0);
    let mut last = None;

    for (pair, given) in pairs.chunks(2).zip(scores) {
        let member = &pair[1];
        let old = typed!(ctx, key, ZSet).and_then(|z| z.score(member));
        last = options.next(old, given)?;

        let Some(score) = last else {
            continue;
        };

        if old == Some(score) {
            continue;
        }

        typed_or_insert!(ctx, key, ZSet).insert(member, score);

        match old {
            None => added += 1,
            Some(_) => updated += 1,
        }
    }

    if added + updated > 0 {
        ctx.record(args);
    }

    Ok(if options.increment {
        last.map_or(Reply::Null, score_reply)
    } else if options.changed {
        Reply::Int(added + updated)
    } else {
        Reply::Int(added)
    })
}

/// Pops up to `count` members from the first key that has any.
fn pop_many(ctx: &mut Context, wanted: MultiPop) -> Result {
    let end = if wanted.first {
        End::Lowest
    } else {
        End::Highest
    };

    for key in wanted.keys {
        let popped = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| z.pop(wanted.count, end));

        if popped.is_empty() {
            continue;
        }

        let pairs = popped
            .iter()
            .map(|(m, s)| Reply::Array(vec![Reply::Bulk(m.clone()), score_reply(*s)]))
            .collect();
        ctx.log
            .zrem(key, popped.into_iter().map(|(member, _)| member));
        ctx.remove_if_empty(key);
        return Ok(Reply::Array(vec![
            Reply::Bulk(key.clone()),
            Reply::Array(pairs),
        ]));
    }

    Ok(Reply::NullArray)
}

/// `ZRANDMEMBER key [count [WITHSCORES]]`
fn random_member(ctx: &mut Context, key: &[u8], options: &[Bytes]) -> Result {
    let (pick, with_scores) = match options {
        [] => (Pick::One, false),
        [n] => (Pick::parse(Some(n))?, false),
        [n, word] if word.eq_ignore_ascii_case(b"WITHSCORES") => (Pick::parse(Some(n))?, true),
        _ => return Err(Error::Syntax),
    };
    let seed = ctx.db.rng.draw();
    let picked = match typed!(ctx, key, ZSet) {
        Some(set) => sample(
            set.len(),
            pick,
            seed,
            |r| set.random(r),
            |(member, _)| member,
            || set.iter(),
        ),
        None => Vec::new(),
    };

    if pick == Pick::One {
        return Ok(picked
            .first()
            .map_or(Reply::Null, |(member, _)| Reply::Bulk(member.to_vec())));
    }

    let mut items = Vec::new();
    let mut size = ReplySize::default();

    for (member, score) in picked {
        size.add(member.len())?;
        member_reply(&mut items, member, score, with_scores);
    }

    Ok(Reply::Array(items))
}

/// `ZPOPMIN key [count]`, logged as the removal it amounts to.
fn pop(ctx: &mut Context, key: &Bytes, count: &[Bytes], end: End) -> Result {
    let count = match count {
        [] => 1,
        [n] => parse_int(n)
            .ok()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or(Error::Other("ERR value is out of range, must be positive"))?,
        _ => return Err(Error::Syntax),
    };

    let popped = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| z.pop(count, end));
    let mut items = Vec::new();

    for (member, score) in &popped {
        member_reply(&mut items, member.as_slice(), *score, true);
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
        let popped = typed!(ctx, key, ZSet).and_then(|z| z.pop(1, end).pop());

        let Some((member, score)) = popped else {
            continue;
        };

        let mut items = vec![Reply::Bulk(key.clone())];
        member_reply(&mut items, member.as_slice(), score, true);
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

    Ok(Reply::count(removed))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: ZSetCmd, args: &[Bytes]) -> Result {
    use ZSetCmd as C;

    match (command, args) {
        (C::Zadd, [_, key, rest @ ..]) => add(ctx, args, key, rest),
        (C::Zrem, [_, key, members @ ..]) => remove(ctx, args, key, members),
        (C::Zscore, [_, key, member]) => Ok(typed!(ctx, key, ZSet)
            .and_then(|z| z.score(member))
            .map_or(Reply::Null, score_reply)),
        (C::Zcard, [_, key]) => Ok(Reply::count(typed!(ctx, key, ZSet).map_or(0, |z| z.len()))),
        (C::Zrank, [_, key, member, option @ ..]) if option.len() <= 1 => {
            let with_score = with_score(option)?;
            let found =
                typed!(ctx, key, ZSet).and_then(|z| Some((z.rank(member)?, z.score(member)?)));
            Ok(rank_reply(found, with_score))
        }
        (C::Zrange, [_, key, start, stop, options @ ..]) => {
            if_there(ctx, key, options, |ctx, options| {
                ranged(ctx, key, start, stop, options)
            })
        }
        (C::Zrevrangebyscore, [_, key, max, min, options @ ..]) => {
            if_there(ctx, key, options, |ctx, options| {
                let mut all = vec![b"BYSCORE".to_vec(), b"REV".to_vec()];
                all.extend_from_slice(options);
                ranged(ctx, key, max, min, &all)
            })
        }
        (C::Zunion, [_, rest @ ..]) => combined(ctx, Combine::Union, rest),
        (C::Zinter, [_, rest @ ..]) => combined(ctx, Combine::Inter, rest),
        (C::Zdiff, [_, rest @ ..]) => combined(ctx, Combine::Diff, rest),
        (C::Zunionstore, [_, to, rest @ ..]) => store(ctx, args, Combine::Union, to, rest),
        (C::Zinterstore, [_, to, rest @ ..]) => store(ctx, args, Combine::Inter, to, rest),
        (C::Zdiffstore, [_, to, rest @ ..]) => store(ctx, args, Combine::Diff, to, rest),
        (C::Zrevrange, [_, key, start, stop, options @ ..]) => {
            reversed(ctx, key, start, stop, options)
        }
        (C::Zrevrank, [_, key, member, option @ ..]) if option.len() <= 1 => {
            let with_score = with_score(option)?;
            let found = typed!(ctx, key, ZSet)
                .and_then(|z| Some((z.len() - 1 - z.rank(member)?, z.score(member)?)));
            Ok(rank_reply(found, with_score))
        }
        (C::Zremrangebyrank, [_, key, start, stop]) => remove_by_rank(ctx, args, key, start, stop),
        (C::Zremrangebyscore, [_, key, min, max]) => remove_by_score(ctx, args, key, min, max),
        (C::Zmpop, [_, rest @ ..]) => pop_many(ctx, MultiPop::parse(rest, ["MIN", "MAX"])?),
        (C::Bzmpop, [_, _, rest @ ..]) => {
            block_timeout(Blocks::First, args)?;
            pop_many(ctx, MultiPop::parse(rest, ["MIN", "MAX"])?)
        }
        (C::Zrandmember, [_, key, options @ ..]) => random_member(ctx, key, options),
        (C::Zrangestore, _) => store_range(ctx, args),
        (C::Zrangebylex, [_, key, min, max, limit @ ..]) => {
            if_there(ctx, key, limit, |ctx, limit| {
                by_lex(ctx, key, min, max, limit, false)
            })
        }
        (C::Zrevrangebylex, [_, key, max, min, limit @ ..]) => {
            if_there(ctx, key, limit, |ctx, limit| {
                by_lex(ctx, key, max, min, limit, true)
            })
        }
        (C::Zlexcount, [_, key, min, max]) => {
            let (found, _) = select(ctx, key, min, max, &[b"BYLEX".to_vec()])?;
            Ok(Reply::count(found.len()))
        }
        (C::Zremrangebylex, [_, key, min, max]) => {
            let (found, _) = select(ctx, key, min, max, &[b"BYLEX".to_vec()])?;
            let gone = found.into_iter().map(|(m, _)| m).collect();
            remove_members(ctx, key, gone, args)
        }
        (C::Zintercard, [_, rest @ ..]) => intersection_size(ctx, rest),
        (C::Bzpopmin, [_, keys @ .., _]) => {
            block_timeout(Blocks::Last, args)?;
            pop_first(ctx, keys, End::Lowest)
        }
        (C::Bzpopmax, [_, keys @ .., _]) => {
            block_timeout(Blocks::Last, args)?;
            pop_first(ctx, keys, End::Highest)
        }
        (C::Zincrby, [_, key, by, member]) => increment(ctx, args, key, by, member),
        (C::Zmscore, [_, key, members @ ..]) => scores(ctx, key, members),
        (C::Zcount, [_, key, min, max]) => {
            let (min, max) = (bound(min)?, bound(max)?);
            let count = typed!(ctx, key, ZSet).map_or(0, |z| z.between(min, max).1);
            Ok(Reply::count(count))
        }
        (C::Zrangebyscore, [_, key, min, max, options @ ..]) => {
            if_there(ctx, key, options, |ctx, options| {
                by_score(ctx, key, min, max, options)
            })
        }
        (C::Zpopmin, [_, key, count @ ..]) => pop(ctx, key, count, End::Lowest),
        (C::Zpopmax, [_, key, count @ ..]) => pop(ctx, key, count, End::Highest),
        (C::Zscan, [_, key, cursor, options @ ..]) => scan(ctx, key, cursor, options),
        _ => Err(Error::Arity),
    }
}

fn remove(ctx: &mut Context, args: &[Bytes], key: &Bytes, members: &[Bytes]) -> Result {
    let removed = match typed!(ctx, key, ZSet) {
        Some(z) => members.iter().filter(|m| z.remove(m)).count(),
        None => 0,
    };

    if removed > 0 {
        ctx.remove_if_empty(key);
        ctx.record(args);
    }

    Ok(Reply::count(removed))
}

fn reversed(
    ctx: &mut Context,
    key: &Bytes,
    start: &Bytes,
    stop: &Bytes,
    options: &[Bytes],
) -> Result {
    if_there(ctx, key, options, |ctx, options| {
        if !options
            .iter()
            .all(|o| o.eq_ignore_ascii_case(b"WITHSCORES"))
        {
            return Err(Error::Syntax);
        }

        let mut all = vec![b"REV".to_vec()];
        all.extend_from_slice(options);
        ranged(ctx, key, start, stop, &all)
    })
}

fn remove_by_rank(
    ctx: &mut Context,
    args: &[Bytes],
    key: &Bytes,
    start: &[u8],
    stop: &[u8],
) -> Result {
    let (start, stop) = (parse_int(start)?, parse_int(stop)?);
    let gone = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| {
        let (skip, take) = range(start, stop, z.len());
        z.range(skip, take).map(|(m, _)| m.to_vec()).collect()
    });
    remove_members(ctx, key, gone, args)
}

fn remove_by_score(
    ctx: &mut Context,
    args: &[Bytes],
    key: &Bytes,
    min: &[u8],
    max: &[u8],
) -> Result {
    let (min, max) = (bound(min)?, bound(max)?);
    let gone = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| {
        z.by_score(min, max).map(|(m, _)| m.to_vec()).collect()
    });
    remove_members(ctx, key, gone, args)
}

fn increment(ctx: &mut Context, args: &[Bytes], key: &Bytes, by: &[u8], member: &Bytes) -> Result {
    let by = parse_float(by)?;
    let current = typed!(ctx, key, ZSet).and_then(|z| z.score(member));
    let next = current.unwrap_or(0.0) + by;

    if next.is_nan() {
        return Err(Error::Other("ERR resulting score is not a number (NaN)"));
    }

    // As with `ZADD`, a score that stays is no change.
    if current != Some(next) {
        typed_or_insert!(ctx, key, ZSet).insert(member, next);
        ctx.record(args);
    }

    Ok(score_reply(next))
}

fn scores(ctx: &mut Context, key: &Bytes, members: &[Bytes]) -> Result {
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

fn scan(ctx: &mut Context, key: &Bytes, cursor: &Bytes, options: &[Bytes]) -> Result {
    let set = typed!(ctx, key, ZSet);
    let options = ScanArgs::wanted(options, set.is_some());
    let scan = ScanArgs::parse_with(cursor, options, Some(b"NOSCORES"))?;

    match set {
        // A small set replies whole, in score order, as Valkey does.
        Some(z) if z.len() <= SMALL => {
            let mut found = Vec::new();

            for (member, score) in z.iter().filter(|(m, _)| scan.matches(m)) {
                member_reply(&mut found, member, score, !scan.names_only);
            }

            Ok(scan_page(0, found))
        }
        None => Ok(scan_page(0, Vec::new())),
        Some(z) => Ok(scan.page(|cursor, count, found| {
            z.scan(cursor, count, |member, score| {
                if scan.matches(member) {
                    member_reply(found, member, score, !scan.names_only);
                }
            })
        })),
    }
}
