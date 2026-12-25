use super::table::ZSetCmd;
use super::{
    Blocks, Context, Error, MultiPop, Result, ScanArgs, block_timeout, parse_float, parse_int,
    range, sample, scan_page, typed, typed_or_insert,
};
use std::collections::HashMap;
use std::ops::Bound;

use crate::collections::{SMALL, SortedSet};
use crate::db::{Bytes, End, Value};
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

/// A lexical limit: `[a`, `(a`, `-` or `+`. The outer `None` is `+` as a
/// lower limit or `-` as an upper one, which nothing satisfies.
fn lex_bound(arg: &[u8], upper: bool) -> std::result::Result<Option<Bound<&[u8]>>, Error> {
    Ok(match arg {
        b"-" => (!upper).then_some(Bound::Unbounded),
        b"+" => upper.then_some(Bound::Unbounded),
        [b'[', rest @ ..] => Some(Bound::Included(rest)),
        [b'(', rest @ ..] => Some(Bound::Excluded(rest)),
        _ => return Err(Error::Other("ERR min or max not valid string range item")),
    })
}

#[derive(Clone, Copy, PartialEq)]
enum By {
    Rank,
    Score,
    Lex,
}

/// `ZRANGE key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count] [WITHSCORES]`.
/// With `REV`, `BYSCORE` and `BYLEX` take the upper limit first.
fn ranged(ctx: &mut Context, key: &[u8], start: &[u8], stop: &[u8], options: &[Bytes]) -> Result {
    let (found, with_scores) = select(ctx, key, start, stop, options)?;
    let mut items = Vec::new();

    for (member, score) in found {
        member_reply(&mut items, &member, score, with_scores);
    }

    Ok(Reply::Array(items))
}

/// The members a `ZRANGE` means, and whether it asked for their scores.
fn select(
    ctx: &mut Context,
    key: &[u8],
    start: &[u8],
    stop: &[u8],
    options: &[Bytes],
) -> std::result::Result<(Vec<(Bytes, f64)>, bool), Error> {
    let (mut by, mut reverse, mut with_scores, mut limit) = (By::Rank, false, false, None);
    let mut options = options.iter();

    while let Some(option) = options.next() {
        match option.to_ascii_uppercase().as_slice() {
            b"BYSCORE" if by != By::Lex => by = By::Score,
            b"BYLEX" if by != By::Score => by = By::Lex,
            b"REV" => reverse = true,
            b"WITHSCORES" => with_scores = true,
            b"LIMIT" => {
                let offset = parse_int(options.next().ok_or(Error::Syntax)?)?;
                let count = parse_int(options.next().ok_or(Error::Syntax)?)?;
                limit = Some((offset, count));
            }
            _ => return Err(Error::Syntax),
        }
    }

    if limit.is_some() && by == By::Rank {
        return Err(Error::Other(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ));
    }

    if with_scores && by == By::Lex {
        return Err(Error::Other(
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
        ));
    }

    let (min, max) = if reverse && by != By::Rank {
        (stop, start)
    } else {
        (start, stop)
    };
    let (mut offset, count) = limit.unwrap_or((0, -1));
    let count = usize::try_from(count).unwrap_or(usize::MAX);

    let found: Vec<(&[u8], f64)> = match by {
        By::Rank => {
            let (start, stop) = (parse_int(start)?, parse_int(stop)?);
            typed!(ctx, key, ZSet).map_or(Vec::new(), |z| {
                let (skip, take) = range(start, stop, z.len());

                if reverse {
                    z.range(z.len() - skip - take, take).rev().collect()
                } else {
                    z.range(skip, take).collect()
                }
            })
        }
        By::Score => {
            let (min, max) = (bound(min)?, bound(max)?);
            typed!(ctx, key, ZSet).map_or(Vec::new(), |z| {
                let (skip, len) = z.between(min, max);
                // Only what `LIMIT` asks for.
                let past = usize::try_from(offset).unwrap_or(len).min(len);
                let take = count.min(len - past);
                offset = offset.min(0);

                if reverse {
                    let end = skip + len - past;
                    z.range(end - take, take).rev().collect()
                } else {
                    z.range(skip + past, take).collect()
                }
            })
        }
        By::Lex => {
            let (min, max) = (lex_bound(min, false)?, lex_bound(max, true)?);

            match (typed!(ctx, key, ZSet), min, max) {
                (Some(z), Some(min), Some(max)) => {
                    let within = |m: &[u8]| std::ops::RangeBounds::<[u8]>::contains(&(min, max), m);
                    let mut found: Vec<_> = z.iter().filter(|(m, _)| within(m)).collect();

                    if reverse {
                        found.reverse();
                    }

                    found
                }
                _ => Vec::new(),
            }
        }
    };

    let selected = match usize::try_from(offset) {
        Ok(offset) => found
            .into_iter()
            .skip(offset)
            .take(count)
            .map(|(member, score)| (member.to_vec(), score))
            .collect(),
        Err(_) => Vec::new(),
    };

    Ok((selected, with_scores))
}

/// `ZRANGEBYLEX key min max [LIMIT offset count]` and its reverse.
fn by_lex(
    ctx: &mut Context,
    key: &[u8],
    start: &[u8],
    stop: &[u8],
    limit: &[Bytes],
    reverse: bool,
) -> Result {
    let mut options = vec![b"BYLEX".to_vec()];

    if reverse {
        options.push(b"REV".to_vec());
    }

    match limit {
        [] => {}
        [word, _, _] if word.eq_ignore_ascii_case(b"LIMIT") => options.extend_from_slice(limit),
        _ => return Err(Error::Syntax),
    }

    ranged(ctx, key, start, stop, &options)
}

/// `ZRANGESTORE dst src start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count]`
fn store_range(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, to, from, start, stop, options @ ..] = args else {
        return Err(Error::Arity);
    };

    if options
        .iter()
        .any(|o| o.eq_ignore_ascii_case(b"WITHSCORES"))
    {
        return Err(Error::Syntax);
    }

    let (found, _) = select(ctx, from, start, stop, options)?;
    let size = found.len();
    let existed = ctx.db.remove(to).is_some();

    if size > 0 {
        let mut set = SortedSet::default();

        for (member, score) in found {
            set.insert(&member, score);
        }

        ctx.db.set(to, Value::ZSet(set), ctx.now);
    }

    if existed || size > 0 {
        ctx.record(args);
    }

    Ok(Reply::Int(size as i64))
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
    let (count, with_scores) = match options {
        [] => (None, false),
        [n] => (Some(parse_int(n)?), false),
        [n, word] if word.eq_ignore_ascii_case(b"WITHSCORES") => (Some(parse_int(n)?), true),
        _ => return Err(Error::Syntax),
    };
    let seed = ctx.db.rng.draw();
    let set = typed!(ctx, key, ZSet);
    let members: Vec<(&[u8], f64)> = set.iter().flat_map(|z| z.iter()).collect();
    let picked = sample(members.len(), count.unwrap_or(1), seed)?;

    if count.is_none() {
        return Ok(picked
            .first()
            .map_or(Reply::Null, |&i| Reply::Bulk(members[i].0.to_vec())));
    }

    let mut items = Vec::new();

    for i in picked {
        member_reply(&mut items, members[i].0, members[i].1, with_scores);
    }

    Ok(Reply::Array(items))
}

/// `ZINTERCARD numkeys key... [LIMIT n]`
fn intersection_size(ctx: &mut Context, rest: &[Bytes]) -> Result {
    let (numkeys, rest) = rest.split_first().ok_or(Error::Arity)?;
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
    let wanted = CombineArgs {
        keys,
        weights: vec![1.0; numkeys],
        aggregate: |a, _| a,
        with_scores: false,
    };
    let size = combine(ctx, Combine::Inter, &wanted)?.len();
    let size = if limit == 0 { size } else { size.min(limit) };
    Ok(Reply::Int(size as i64))
}

#[derive(Clone, Copy, PartialEq)]
enum Combine {
    Union,
    Inter,
    Diff,
}

/// The options shared by `ZUNION` and its relatives.
struct CombineArgs<'a> {
    keys: &'a [Bytes],
    weights: Vec<f64>,
    aggregate: fn(f64, f64) -> f64,
    with_scores: bool,
}

/// Infinities that cancel count as 0, as in Valkey.
fn number_or_zero(n: f64) -> f64 {
    if n.is_nan() { 0.0 } else { n }
}

/// `numkeys key... [WEIGHTS w...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]`
fn combine_args(
    operation: Combine,
    rest: &[Bytes],
    storing: bool,
) -> std::result::Result<CombineArgs<'_>, Error> {
    let (numkeys, rest) = rest.split_first().ok_or(Error::Arity)?;
    let numkeys = usize::try_from(parse_int(numkeys)?)
        .ok()
        .filter(|&n| n > 0)
        .ok_or(Error::Other("ERR at least 1 input key is needed"))?;

    if numkeys > rest.len() {
        return Err(Error::Syntax);
    }

    let (keys, mut options) = rest.split_at(numkeys);
    let mut parsed = CombineArgs {
        keys,
        weights: vec![1.0; numkeys],
        aggregate: |a, b| number_or_zero(a + b),
        with_scores: false,
    };

    while let [option, rest @ ..] = options {
        options = rest;

        match option.to_ascii_uppercase().as_slice() {
            b"WEIGHTS" if operation != Combine::Diff && options.len() >= numkeys => {
                for (weight, arg) in parsed.weights.iter_mut().zip(options) {
                    *weight = parse_float(arg)
                        .map_err(|_| Error::Other("ERR weight value is not a float"))?;
                }

                options = &options[numkeys..];
            }
            b"AGGREGATE" if operation != Combine::Diff => {
                let (kind, rest) = options.split_first().ok_or(Error::Syntax)?;
                parsed.aggregate = match kind.to_ascii_uppercase().as_slice() {
                    b"SUM" => |a, b| number_or_zero(a + b),
                    b"MIN" => f64::min,
                    b"MAX" => f64::max,
                    _ => return Err(Error::Syntax),
                };
                options = rest;
            }
            b"WITHSCORES" if !storing => parsed.with_scores = true,
            _ => return Err(Error::Syntax),
        }
    }

    Ok(parsed)
}

/// The members of one input. A set counts as scoring 1 everywhere.
fn scores_of(ctx: &mut Context, key: &[u8]) -> std::result::Result<HashMap<Bytes, f64>, Error> {
    Ok(match ctx.value(key) {
        None => HashMap::new(),
        Some(Value::ZSet(z)) => z.iter().map(|(m, s)| (m.to_vec(), s)).collect(),
        Some(Value::Set(s)) => s.iter().map(|m| (m.to_vec(), 1.0)).collect(),
        Some(_) => return Err(Error::WrongType),
    })
}

/// The result of combining the inputs, lowest score first.
fn combine(
    ctx: &mut Context,
    operation: Combine,
    wanted: &CombineArgs,
) -> std::result::Result<SortedSet, Error> {
    let mut inputs = Vec::new();

    // Every input is read first, so that a wrong type is always reported.
    for (key, &weight) in wanted.keys.iter().zip(&wanted.weights) {
        let mut scores = scores_of(ctx, key)?;

        for score in scores.values_mut() {
            *score = number_or_zero(*score * weight);
        }

        inputs.push(scores);
    }

    let mut inputs = inputs.into_iter();
    let mut result = inputs.next().unwrap_or_default();

    for input in inputs {
        match operation {
            Combine::Union => {
                for (member, score) in input {
                    result
                        .entry(member)
                        .and_modify(|old| *old = (wanted.aggregate)(*old, score))
                        .or_insert(score);
                }
            }
            Combine::Inter => result.retain(|member, old| {
                input
                    .get(member)
                    .inspect(|&&score| *old = (wanted.aggregate)(*old, score))
                    .is_some()
            }),
            Combine::Diff => result.retain(|member, _| !input.contains_key(member)),
        }
    }

    let mut sorted = SortedSet::default();

    for (member, score) in result {
        sorted.insert(&member, score);
    }

    Ok(sorted)
}

fn combined(ctx: &mut Context, operation: Combine, rest: &[Bytes]) -> Result {
    let wanted = combine_args(operation, rest, false)?;
    let result = combine(ctx, operation, &wanted)?;
    let mut items = Vec::new();

    for (member, score) in result.iter() {
        member_reply(&mut items, member, score, wanted.with_scores);
    }

    Ok(Reply::Array(items))
}

fn store(
    ctx: &mut Context,
    args: &[Bytes],
    operation: Combine,
    to: &Bytes,
    rest: &[Bytes],
) -> Result {
    let wanted = combine_args(operation, rest, true)?;
    let result = combine(ctx, operation, &wanted)?;
    let size = result.len();
    let existed = ctx.db.remove(to).is_some();

    if size > 0 {
        ctx.db.set(to, Value::ZSet(result), ctx.now);
    }

    if existed || size > 0 {
        ctx.record(args);
    }
    Ok(Reply::Int(size as i64))
}

/// `ZPOPMIN key [count]`, logged as the removal it amounts to.
fn pop(ctx: &mut Context, key: &Bytes, count: &[Bytes], end: End) -> Result {
    let count = match count {
        [] => 1,
        [n] => usize::try_from(parse_int(n)?)
            .map_err(|_| Error::Other("ERR value is out of range, must be positive"))?,
        _ => return Err(Error::Syntax),
    };

    let popped = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| z.pop(count, end));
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
        let popped = typed!(ctx, key, ZSet).and_then(|z| z.pop(1, end).pop());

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
        (C::Zadd, [_, key, rest @ ..]) => add(ctx, args, key, rest),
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
        (C::Zrank, [_, key, member]) => Ok(typed!(ctx, key, ZSet)
            .and_then(|z| z.rank(member))
            .map_or(Reply::Null, |i| Reply::Int(i as i64))),
        (C::Zrange, [_, key, start, stop, options @ ..]) => ranged(ctx, key, start, stop, options),
        (C::Zrevrangebyscore, [_, key, max, min, options @ ..]) => {
            let mut all = vec![b"BYSCORE".to_vec(), b"REV".to_vec()];
            all.extend_from_slice(options);
            ranged(ctx, key, max, min, &all)
        }
        (C::Zunion, [_, rest @ ..]) => combined(ctx, Combine::Union, rest),
        (C::Zinter, [_, rest @ ..]) => combined(ctx, Combine::Inter, rest),
        (C::Zdiff, [_, rest @ ..]) => combined(ctx, Combine::Diff, rest),
        (C::Zunionstore, [_, to, rest @ ..]) => store(ctx, args, Combine::Union, to, rest),
        (C::Zinterstore, [_, to, rest @ ..]) => store(ctx, args, Combine::Inter, to, rest),
        (C::Zdiffstore, [_, to, rest @ ..]) => store(ctx, args, Combine::Diff, to, rest),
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

                for (member, score) in z.range(z.len() - skip - take, take).rev() {
                    member_reply(&mut items, member, score, with_scores);
                }
            }

            Ok(Reply::Array(items))
        }
        (C::Zrevrank, [_, key, member]) => Ok(typed!(ctx, key, ZSet)
            .and_then(|z| Some(z.len() - 1 - z.rank(member)?))
            .map_or(Reply::Null, |i| Reply::Int(i as i64))),
        (C::Zremrangebyrank, [_, key, start, stop]) => {
            let (start, stop) = (parse_int(start)?, parse_int(stop)?);
            let gone = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| {
                let (skip, take) = range(start, stop, z.len());
                z.range(skip, take).map(|(m, _)| m.to_vec()).collect()
            });
            remove_members(ctx, key, gone, args)
        }
        (C::Zremrangebyscore, [_, key, min, max]) => {
            let (min, max) = (bound(min)?, bound(max)?);
            let gone = typed!(ctx, key, ZSet).map_or(Vec::new(), |z| {
                z.by_score(min, max).map(|(m, _)| m.to_vec()).collect()
            });
            remove_members(ctx, key, gone, args)
        }
        (C::Zmpop, [_, rest @ ..]) => pop_many(ctx, MultiPop::parse(rest, ["MIN", "MAX"])?),
        (C::Bzmpop, [_, _, rest @ ..]) => {
            block_timeout(Blocks::First, args)?;
            pop_many(ctx, MultiPop::parse(rest, ["MIN", "MAX"])?)
        }
        (C::Zrandmember, [_, key, options @ ..]) => random_member(ctx, key, options),
        (C::Zrangestore, _) => store_range(ctx, args),
        (C::Zrangebylex, [_, key, min, max, limit @ ..]) => {
            by_lex(ctx, key, min, max, limit, false)
        }
        (C::Zrevrangebylex, [_, key, max, min, limit @ ..]) => {
            by_lex(ctx, key, max, min, limit, true)
        }
        (C::Zlexcount, [_, key, min, max]) => {
            let (found, _) = select(ctx, key, min, max, &[b"BYLEX".to_vec()])?;
            Ok(Reply::Int(found.len() as i64))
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
        (C::Zincrby, [_, key, by, member]) => {
            let by = parse_float(by)?;
            let current = typed!(ctx, key, ZSet).and_then(|z| z.score(member));
            let next = current.unwrap_or(0.0) + by;

            if next.is_nan() {
                return Err(Error::Other("ERR resulting score is not a number (NaN)"));
            }

            typed_or_insert!(ctx, key, ZSet).insert(member, next);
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
            let count = typed!(ctx, key, ZSet).map_or(0, |z| z.between(min, max).1);
            Ok(Reply::Int(count as i64))
        }
        (C::Zrangebyscore, [_, key, min, max, options @ ..]) => {
            by_score(ctx, key, min, max, options)
        }
        (C::Zpopmin, [_, key, count @ ..]) => pop(ctx, key, count, End::Lowest),
        (C::Zpopmax, [_, key, count @ ..]) => pop(ctx, key, count, End::Highest),
        (C::Zscan, [_, key, cursor, options @ ..]) => {
            let set = typed!(ctx, key, ZSet);
            let scan = ScanArgs::parse(cursor, options)?;

            match set {
                // A small set replies whole, in score order, as Valkey does.
                Some(z) if z.len() <= SMALL => {
                    let mut found = Vec::new();

                    for (member, score) in z.iter().filter(|(m, _)| scan.matches(m)) {
                        member_reply(&mut found, member, score, true);
                    }

                    Ok(scan_page(0, found))
                }
                None => Ok(scan_page(0, Vec::new())),
                Some(z) => Ok(scan.page(|cursor, count, found| {
                    z.scan(cursor, count, |member, score| {
                        if scan.matches(member) {
                            member_reply(found, member, score, true);
                        }
                    })
                })),
            }
        }
        _ => Err(Error::Arity),
    }
}
