//! Unions, intersections and differences.

use super::*;
use crate::db::Score;

/// `ZINTERCARD numkeys key... [LIMIT n]`
pub(super) fn intersection_size(ctx: &mut Context, rest: &[Bytes]) -> Result {
    let (numkeys, rest) = rest.split_first().ok_or(Error::Arity)?;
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
    let wanted = CombineArgs {
        keys,
        weights: vec![1.0; numkeys],
        aggregate: |a, _| a,
        with_scores: false,
    };
    let size = combine(ctx, Combine::Inter, &wanted)?.len();
    let size = if limit == 0 { size } else { size.min(limit) };
    Ok(Reply::count(size))
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Combine {
    Union,
    Inter,
    Diff,
}

/// The options shared by `ZUNION` and its relatives.
pub(super) struct CombineArgs<'a> {
    keys: &'a [Bytes],
    weights: Vec<f64>,
    aggregate: fn(f64, f64) -> f64,
    with_scores: bool,
}

/// Infinities that cancel count as 0, as in Valkey.
pub(super) fn number_or_zero(n: f64) -> f64 {
    if n.is_nan() { 0.0 } else { n }
}

/// `numkeys key... [WEIGHTS w...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]`
pub(super) fn combine_args(
    operation: Combine,
    rest: &[Bytes],
    storing: bool,
) -> std::result::Result<CombineArgs<'_>, Error> {
    let (numkeys, rest) = rest.split_first().ok_or(Error::Arity)?;
    let numkeys = usize::try_from(parse_int(numkeys)?)
        .ok()
        .filter(|&n| n > 0)
        .ok_or_else(|| {
            let name = match operation {
                Combine::Union => "zunion",
                Combine::Inter => "zinter",
                Combine::Diff => "zdiff",
            };
            let store = if storing { "store" } else { "" };
            Error::Named(format!(
                "ERR at least 1 input key is needed for '{name}{store}' command"
            ))
        })?;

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
pub(super) fn scores_of(
    ctx: &mut Context,
    key: &[u8],
) -> std::result::Result<HashMap<Bytes, f64>, Error> {
    Ok(match ctx.value(key) {
        None => HashMap::new(),
        Some(Value::ZSet(z)) => z.iter().map(|(m, s)| (m.to_vec(), s)).collect(),
        Some(Value::Set(s)) => s.iter().map(|m| (m.to_vec(), 1.0)).collect(),
        Some(_) => return Err(Error::WrongType),
    })
}

/// The result of combining the inputs, lowest score first.
pub(super) fn combine(
    ctx: &mut Context,
    operation: Combine,
    wanted: &CombineArgs,
) -> std::result::Result<HashMap<Bytes, f64>, Error> {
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

    Ok(result)
}

pub(super) fn combined(ctx: &mut Context, operation: Combine, rest: &[Bytes]) -> Result {
    let wanted = combine_args(operation, rest, false)?;
    // Sorted where it is, in the order of a sorted set, which is not worth
    // building for a reply.
    let mut result: Vec<(Bytes, Score)> = combine(ctx, operation, &wanted)?
        .into_iter()
        // As a sorted set keeps it: -0.0 would sort apart from 0.0.
        .map(|(member, score)| (member, Score(if score == 0.0 { 0.0 } else { score })))
        .collect();
    result.sort_unstable_by(|a, b| (a.1, &a.0).cmp(&(b.1, &b.0)));
    let mut items = Vec::new();

    for (member, Score(score)) in result {
        member_reply(&mut items, member, score, wanted.with_scores);
    }

    Ok(Reply::Array(items))
}

pub(super) fn store(
    ctx: &mut Context,
    args: &[Bytes],
    operation: Combine,
    to: &Bytes,
    rest: &[Bytes],
) -> Result {
    let wanted = combine_args(operation, rest, true)?;
    let mut result = SortedSet::default();

    for (member, score) in combine(ctx, operation, &wanted)? {
        result.insert(&member, score);
    }

    let size = result.len();
    let stored = (size > 0).then(|| Value::ZSet(result));
    let existed = ctx.db.store(to, stored, ctx.now);

    if existed || size > 0 {
        ctx.record(args);
    }
    Ok(Reply::count(size))
}
