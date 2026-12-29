//! Members picked by rank, score or name, in either direction.

use super::*;

/// `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]`
pub(super) fn by_score(
    ctx: &mut Context,
    key: &[u8],
    min: &[u8],
    max: &[u8],
    options: &[Bytes],
) -> Result {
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

/// Runs `read` with `options` but for `XX`, with which a missing set is told
/// from one that has nothing in the range.
pub(super) fn if_there(
    ctx: &mut Context,
    key: &[u8],
    options: &[Bytes],
    read: impl FnOnce(&mut Context, &[Bytes]) -> Result,
) -> Result {
    let is_xx = |word: &Bytes| word.eq_ignore_ascii_case(b"XX");

    if !options.iter().any(is_xx) {
        return read(ctx, options);
    }

    let rest: Vec<Bytes> = options.iter().filter(|w| !is_xx(w)).cloned().collect();
    let found = read(ctx, &rest)?;

    Ok(if ctx.db.value(key).is_some() {
        found
    } else {
        Reply::NullArray
    })
}

/// A lexical limit: `[a`, `(a`, `-` or `+`. The outer `None` is `+` as a
/// lower limit or `-` as an upper one, which nothing satisfies.
pub(super) fn lex_bound(
    arg: &[u8],
    upper: bool,
) -> std::result::Result<Option<Bound<&[u8]>>, Error> {
    Ok(match arg {
        b"-" => (!upper).then_some(Bound::Unbounded),
        b"+" => upper.then_some(Bound::Unbounded),
        [b'[', rest @ ..] => Some(Bound::Included(rest)),
        [b'(', rest @ ..] => Some(Bound::Excluded(rest)),
        _ => return Err(Error::Other("ERR min or max not valid string range item")),
    })
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum By {
    Rank,
    Score,
    Lex,
}

/// `ZRANGE key start stop [BYSCORE|BYLEX] [REV] [LIMIT offset count] [WITHSCORES]`.
/// With `REV`, `BYSCORE` and `BYLEX` take the upper limit first.
pub(super) fn ranged(
    ctx: &mut Context,
    key: &[u8],
    start: &[u8],
    stop: &[u8],
    options: &[Bytes],
) -> Result {
    let (found, with_scores) = select(ctx, key, start, stop, options)?;
    let mut items = Vec::with_capacity(found.len() * (1 + usize::from(with_scores)));

    for (member, score) in found {
        member_reply(&mut items, member, score, with_scores);
    }

    Ok(Reply::Array(items))
}

/// The members a `ZRANGE` means, and whether it asked for their scores.
pub(super) fn select(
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
            b"BYSCORE" if by == By::Rank => by = By::Score,
            b"BYLEX" if by == By::Rank => by = By::Lex,
            b"REV" if !reverse => reverse = true,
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
pub(super) fn by_lex(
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
pub(super) fn store_range(ctx: &mut Context, args: &[Bytes]) -> Result {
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
    let stored = (size > 0).then(|| {
        let mut set = SortedSet::default();

        for (member, score) in found {
            set.insert(&member, score);
        }

        Value::ZSet(set)
    });
    let existed = ctx.db.store(to, stored, ctx.now);

    if existed || size > 0 {
        ctx.record(args);
    }

    Ok(Reply::count(size))
}
