use super::keys::ExpireIf;
use super::table::HashCmd;
use super::{
    Context, Error, Result, TimeBase, TimeUnit, bulks, float_sum, parse_float, parse_int, sample,
    scan_reply, typed, typed_or_insert,
};
use crate::db::Bytes;
use crate::resp::Reply;

/// The fields of `FIELDS numfields field...`.
fn field_list(args: &[Bytes]) -> std::result::Result<&[Bytes], Error> {
    let [keyword, count, fields @ ..] = args else {
        return Err(Error::Syntax);
    };

    if !keyword.eq_ignore_ascii_case(b"FIELDS") {
        return Err(Error::Syntax);
    }

    if usize::try_from(parse_int(count)?).ok() != Some(fields.len()) || fields.is_empty() {
        return Err(Error::Other(
            "ERR numfields should be greater than 0 and match the provided number of fields",
        ));
    }

    Ok(fields)
}

fn each(fields: &[Bytes], code: impl FnMut(&Bytes) -> i64) -> Reply {
    Reply::Array(fields.iter().map(code).map(Reply::Int).collect())
}

/// `HEXPIRE key time [NX|XX|GT|LT] FIELDS n field...`. Replies per field: -2 no
/// such field, 0 condition not met, 1 set, 2 deleted as the time has passed.
fn expire(ctx: &mut Context, args: &[Bytes], unit: TimeUnit, base: TimeBase) -> Result {
    let [_, key, time, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let at = parse_int(time)?;

    if at < 0 {
        return Err(Error::Other("ERR invalid expire time, must be >= 0"));
    }

    let at = at
        .checked_mul(unit.millis() as i64)
        .and_then(|t| t.checked_add(base.millis(ctx.now) as i64))
        .ok_or(Error::NotInteger)? as u64;
    let start = rest
        .iter()
        .position(|a| a.eq_ignore_ascii_case(b"FIELDS"))
        .ok_or(Error::Syntax)?;
    let condition = ExpireIf::parse(&rest[..start])?;
    let fields = field_list(&rest[start..])?;
    let now = ctx.now;
    let (mut set, mut gone) = (Vec::new(), Vec::new());
    let mut hash = typed!(ctx, key, Hash);

    let reply = each(fields, |field| {
        let Some(hash) = hash.as_deref_mut().filter(|h| h.contains_key(field)) else {
            return -2;
        };

        if !condition.allows(hash.expiry(field), at) {
            0
        } else if at <= now {
            hash.remove(field);
            gone.push(field.clone());
            2
        } else {
            hash.expire_at(field, at);
            set.push(field.clone());
            1
        }
    });

    if !set.is_empty() {
        ctx.db.watch_fields(key);
        ctx.log.hexpire_at(key, at, &set);
    }

    if !gone.is_empty() {
        ctx.remove_if_empty(key);
        ctx.log.hdel(key, gone);
    }

    Ok(reply)
}

/// Per field: -2 no such field, -1 no expiry, or the time left or the time.
fn ttl(ctx: &mut Context, key: &Bytes, rest: &[Bytes], unit: TimeUnit, base: TimeBase) -> Result {
    let fields = field_list(rest)?;
    let (unit, from) = (unit.millis(), base.millis(ctx.now));
    let hash = typed!(ctx, key, Hash);

    Ok(each(fields, |field| {
        match hash.as_ref().filter(|h| h.contains_key(field)) {
            None => -2,
            Some(h) => h.expiry(field).map_or(-1, |at| {
                (at.saturating_sub(from).saturating_add(unit / 2) / unit) as i64
            }),
        }
    }))
}

fn persist(ctx: &mut Context, args: &[Bytes], key: &Bytes, rest: &[Bytes]) -> Result {
    let fields = field_list(rest)?;
    let mut hash = typed!(ctx, key, Hash);
    let mut changed = false;

    let reply = each(fields, |field| {
        let Some(hash) = hash.as_deref_mut().filter(|h| h.contains_key(field)) else {
            return -2;
        };

        if hash.persist(field) {
            changed = true;
            1
        } else {
            -1
        }
    });

    if changed {
        ctx.record(args);
    }

    Ok(reply)
}

/// `HRANDFIELD key [count [WITHVALUES]]`
fn random_field(ctx: &mut Context, key: &Bytes, options: &[Bytes]) -> Result {
    let (count, with_values) = match options {
        [] => (None, false),
        [n] => (Some(parse_int(n)?), false),
        [n, word] if word.eq_ignore_ascii_case(b"WITHVALUES") => (Some(parse_int(n)?), true),
        _ => return Err(Error::Syntax),
    };
    let seed = ctx.db.rng.draw();
    let hash = typed!(ctx, key, Hash);
    let entries: Vec<(&Bytes, &Bytes)> = hash.iter().flat_map(|h| h.iter()).collect();
    let picked = sample(entries.len(), count.unwrap_or(1), seed)?;

    if count.is_none() {
        return Ok(picked
            .first()
            .map_or(Reply::Null, |&i| Reply::Bulk(entries[i].0.clone())));
    }

    let mut items = Vec::new();

    for i in picked {
        items.push(Reply::Bulk(entries[i].0.clone()));

        if with_values {
            items.push(Reply::Bulk(entries[i].1.clone()));
        }
    }

    Ok(Reply::Array(items))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: HashCmd, args: &[Bytes]) -> Result {
    use HashCmd as C;

    match (command, args) {
        (C::Hset, [_, key, pairs @ ..]) if !pairs.is_empty() && pairs.len() % 2 == 0 => {
            let hash = typed_or_insert!(ctx, key, Hash);
            let added = pairs
                .chunks(2)
                .filter(|p| hash.insert(p[0].clone(), p[1].clone()))
                .count();
            ctx.record(args);
            Ok(Reply::Int(added as i64))
        }
        (C::Hget, [_, key, field]) => Ok(typed!(ctx, key, Hash)
            .and_then(|h| h.get(field))
            .map_or(Reply::Null, |v| Reply::Bulk(v.clone()))),
        (C::Hexists, [_, key, field]) => Ok(Reply::Int(
            typed!(ctx, key, Hash)
                .is_some_and(|h| h.contains_key(field))
                .into(),
        )),
        (C::Hdel, [_, key, fields @ ..]) if !fields.is_empty() => {
            let removed = match typed!(ctx, key, Hash) {
                Some(h) => fields.iter().filter(|f| h.remove(f)).count(),
                None => 0,
            };

            if removed > 0 {
                ctx.remove_if_empty(key);
                ctx.record(args);
            }

            Ok(Reply::Int(removed as i64))
        }
        (C::Hlen, [_, key]) => Ok(Reply::Int(
            typed!(ctx, key, Hash).map_or(0, |h| h.len() as i64),
        )),
        (C::Hgetall, [_, key]) => Ok(typed!(ctx, key, Hash)
            .map_or(Reply::Array(Vec::new()), |h| {
                bulks(h.iter().flat_map(|(k, v)| [k, v]))
            })),
        (C::Hkeys, [_, key]) => Ok(
            typed!(ctx, key, Hash).map_or(Reply::Array(Vec::new()), |h| {
                bulks(h.iter().map(|(k, _)| k))
            }),
        ),
        (C::Hvals, [_, key]) => Ok(
            typed!(ctx, key, Hash).map_or(Reply::Array(Vec::new()), |h| {
                bulks(h.iter().map(|(_, v)| v))
            }),
        ),
        (C::Hincrby, [_, key, field, by]) => {
            let by = parse_int(by)?;

            let current = match typed!(ctx, key, Hash).and_then(|h| h.get(field)) {
                Some(v) => parse_int(v)?,
                None => 0,
            };

            let next = current
                .checked_add(by)
                .ok_or(Error::Other("ERR increment or decrement would overflow"))?;
            typed_or_insert!(ctx, key, Hash).update(field.clone(), next.to_string().into_bytes());
            ctx.record(args);
            Ok(Reply::Int(next))
        }
        (C::Hincrbyfloat, [_, key, field, by]) => {
            let by = parse_float(by)?;
            let current = match typed!(ctx, key, Hash).and_then(|h| h.get(field)) {
                Some(v) => parse_float(v)?,
                None => 0.0,
            };
            let value = float_sum(current, by)?;
            let hash = typed_or_insert!(ctx, key, Hash);
            hash.update(field.clone(), value.clone());
            let expiry = hash.expiry(field);
            ctx.log.hset(key, field, &value);

            // `HSET` drops the expiry on replay, so it is set again.
            if let Some(at) = expiry {
                ctx.log.hexpire_at(key, at, std::slice::from_ref(field));
            }

            Ok(Reply::Bulk(value))
        }
        (C::Hexpire, _) => expire(ctx, args, TimeUnit::Seconds, TimeBase::Now),
        (C::Hpexpire, _) => expire(ctx, args, TimeUnit::Millis, TimeBase::Now),
        (C::Hexpireat, _) => expire(ctx, args, TimeUnit::Seconds, TimeBase::Epoch),
        (C::Hpexpireat, _) => expire(ctx, args, TimeUnit::Millis, TimeBase::Epoch),
        (C::Httl, [_, key, rest @ ..]) => ttl(ctx, key, rest, TimeUnit::Seconds, TimeBase::Now),
        (C::Hpttl, [_, key, rest @ ..]) => ttl(ctx, key, rest, TimeUnit::Millis, TimeBase::Now),
        (C::Hexpiretime, [_, key, rest @ ..]) => {
            ttl(ctx, key, rest, TimeUnit::Seconds, TimeBase::Epoch)
        }
        (C::Hpexpiretime, [_, key, rest @ ..]) => {
            ttl(ctx, key, rest, TimeUnit::Millis, TimeBase::Epoch)
        }
        (C::Hpersist, [_, key, rest @ ..]) => persist(ctx, args, key, rest),
        (C::Hrandfield, [_, key, options @ ..]) => random_field(ctx, key, options),
        (C::Hsetnx, [_, key, field, value]) => {
            let hash = typed_or_insert!(ctx, key, Hash);
            let absent = !hash.contains_key(field);

            if absent {
                hash.insert(field.clone(), value.clone());
                ctx.record(args);
            }

            Ok(Reply::Int(absent.into()))
        }
        (C::Hmget, [_, key, fields @ ..]) => {
            let hash = typed!(ctx, key, Hash);
            Ok(Reply::Array(
                fields
                    .iter()
                    .map(|f| {
                        hash.as_ref()
                            .and_then(|h| h.get(f))
                            .map_or(Reply::Null, |v| Reply::Bulk(v.clone()))
                    })
                    .collect(),
            ))
        }
        (C::Hstrlen, [_, key, field]) => Ok(Reply::Int(
            typed!(ctx, key, Hash)
                .and_then(|h| h.get(field))
                .map_or(0, |v| v.len() as i64),
        )),
        (C::Hscan, [_, key, cursor, options @ ..]) => {
            let hash = typed!(ctx, key, Hash);
            let items = hash.iter().flat_map(|h| h.iter());
            scan_reply(cursor, options, items.map(|(f, v)| (f, Some(v.clone()))))
        }
        _ => Err(Error::Arity),
    }
}
