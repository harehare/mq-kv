use super::keys::ExpireIf;
use super::string::{ExpiryChange, time_option};
use super::table::HashCmd;
use super::{
    Context, Error, Pick, ReplySize, Result, ScanArgs, TimeBase, TimeReply, TimeUnit, UnixMillis,
    bulks, float_sum, parse_float, parse_int, sample, typed, typed_or_insert,
};
use crate::db::Bytes;
use crate::entry::Trailing;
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
    let start = rest
        .iter()
        .position(|a| a.eq_ignore_ascii_case(b"FIELDS"))
        .ok_or(Error::Syntax)?;
    let condition = ExpireIf::parse(&rest[..start])?;
    let fields = field_list(&rest[start..])?;
    let at = parse_int(time)?;
    let at = Some(at)
        .filter(|&at| at >= 0)
        .and_then(|at| UnixMillis::resolve(at, unit, base, ctx.now))
        .ok_or(Error::Other(match (unit, base) {
            (TimeUnit::Seconds, TimeBase::Now) => "ERR invalid expire time in 'hexpire' command",
            (TimeUnit::Millis, TimeBase::Now) => "ERR invalid expire time in 'hpexpire' command",
            (TimeUnit::Seconds, TimeBase::Epoch) => {
                "ERR invalid expire time in 'hexpireat' command"
            }
            (TimeUnit::Millis, TimeBase::Epoch) => {
                "ERR invalid expire time in 'hpexpireat' command"
            }
        }))?;
    let now = ctx.now;
    let (mut set, mut gone) = (Vec::new(), Vec::new());
    let mut hash = typed!(ctx, key, Hash);

    let reply = each(fields, |field| {
        let Some(hash) = hash.as_deref_mut().filter(|h| h.contains_key(field)) else {
            return -2;
        };

        if !condition.allows(hash.expiry(field), at) {
            0
        } else if at.is_due(now) {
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
    let from = base.millis(ctx.now);
    let hash = typed!(ctx, key, Hash);

    Ok(each(fields, |field| {
        let reply = match hash.as_ref().filter(|h| h.contains_key(field)) {
            None => TimeReply::Missing,
            Some(h) => h.expiry(field).map_or(TimeReply::Never, |at| {
                TimeReply::Millis(at.get().saturating_sub(from))
            }),
        };
        reply.number(unit)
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

/// Splits the options of `HSETEX` and `HGETEX` from `FIELDS n ...`.
fn split_fields(rest: &[Bytes]) -> std::result::Result<(&[Bytes], &[Bytes]), Error> {
    let start = rest
        .iter()
        .position(|a| a.eq_ignore_ascii_case(b"FIELDS"))
        .ok_or(Error::Syntax)?;
    Ok(rest.split_at(start))
}

/// The absolute time of `EX`, `PX`, `EXAT` or `PXAT` with its value.
fn time(ctx: &Context, name: &[u8], value: &[u8]) -> std::result::Result<UnixMillis, Error> {
    let (unit, base) = time_option(name).ok_or(Error::Syntax)?;

    Some(parse_int(value)?)
        .filter(|&t| t >= 0)
        .and_then(|t| UnixMillis::resolve(t, unit, base, ctx.now))
        .ok_or(Error::Other("ERR invalid expire time"))
}

/// `HSETEX key [NX|XX] [FNX|FXX] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL] FIELDS n field
/// value...`. 1 if the fields were set, 0 if the condition stopped it.
fn set_with_expiry(ctx: &mut Context, key: &Bytes, rest: &[Bytes]) -> Result {
    let (mut options, fields) = split_fields(rest)?;
    let (mut none_exist, mut all_exist, mut keep, mut at) = (false, false, false, None);
    // Whether the key itself must be there.
    let mut there = None;

    while let [option, tail @ ..] = options {
        options = tail;

        match option.to_ascii_uppercase().as_slice() {
            b"FNX" => none_exist = true,
            b"FXX" => all_exist = true,
            b"KEEPTTL" => keep = true,
            word @ (b"NX" | b"XX") => {
                let wanted = word == b"XX";

                if there.replace(wanted).is_some_and(|before| before != wanted) {
                    return Err(Error::Syntax);
                }
            }
            _ => {
                let (value, tail) = options.split_first().ok_or(Error::Syntax)?;

                if at.replace(time(ctx, option, value)?).is_some() {
                    return Err(Error::Syntax);
                }

                options = tail;
            }
        }
    }

    if (none_exist && all_exist) || (keep && at.is_some()) {
        return Err(Error::Syntax);
    }

    let pairs = match fields {
        [_, count, pairs @ ..]
            if !pairs.is_empty()
                && pairs.len() % 2 == 0
                && usize::try_from(parse_int(count)?).ok() == Some(pairs.len() / 2) =>
        {
            pairs
        }
        _ => return Err(Error::Syntax),
    };
    let names: Vec<Bytes> = pairs.iter().step_by(2).cloned().collect();
    let existing = typed!(ctx, key, Hash);

    if there.is_some_and(|wanted| wanted != existing.is_some()) {
        return Ok(Reply::Int(0));
    }

    let holds = |f: &Bytes| existing.as_ref().is_some_and(|h| h.contains_key(f));

    if (none_exist && names.iter().any(holds)) || (all_exist && !names.iter().all(holds)) {
        return Ok(Reply::Int(0));
    }

    let now = ctx.now;
    let hash = typed_or_insert!(ctx, key, Hash);
    // Each field's expiry is logged after it, as `HSET` drops it.
    let mut expiries = Vec::new();

    for pair in pairs.chunks(2) {
        let (field, value) = (pair[0].clone(), pair[1].clone());
        let kept = keep.then(|| hash.expiry(&field)).flatten();
        hash.insert(&field, &value);

        if let Some(at) = at.or(kept) {
            hash.expire_at(&field, at);
            expiries.push((at, field));
        }
    }

    let gone: Vec<Bytes> = if at.is_some_and(|at| at.is_due(now)) {
        names.iter().filter(|f| hash.remove(f)).cloned().collect()
    } else {
        Vec::new()
    };

    let mut command = vec![b"HSET".to_vec(), key.clone()];
    command.extend_from_slice(pairs);
    ctx.record(&command);

    if !gone.is_empty() {
        ctx.remove_if_empty(key);
        ctx.log.hdel(key, gone);
    } else if !expiries.is_empty() {
        ctx.db.watch_fields(key);

        for (at, field) in expiries {
            ctx.log.hexpire_at(key, at, std::slice::from_ref(&field));
        }
    }

    Ok(Reply::Int(1))
}

/// `HGETEX key [EX s|PX ms|EXAT s|PXAT ms|PERSIST] FIELDS n field...`
fn get_with_expiry(ctx: &mut Context, key: &Bytes, rest: &[Bytes]) -> Result {
    let (options, fields) = split_fields(rest)?;
    let fields = field_list(fields)?;
    // `None` leaves the expiry as it is.
    let change = match options {
        [] => None,
        [word] if word.eq_ignore_ascii_case(b"PERSIST") => Some(ExpiryChange::Remove),
        [name, value] => Some(ExpiryChange::Set(time(ctx, name, value)?)),
        _ => return Err(Error::Syntax),
    };
    let now = ctx.now;
    let mut hash = typed!(ctx, key, Hash);
    let mut touched = Vec::new();

    let reply = fields
        .iter()
        .map(|field| {
            let Some(hash) = hash.as_deref_mut() else {
                return Reply::Null;
            };
            let Some(value) = hash.get(field).map(<[u8]>::to_vec) else {
                return Reply::Null;
            };

            match change {
                None => {}
                Some(ExpiryChange::Remove) => {
                    if hash.persist(field) {
                        touched.push(field.clone());
                    }
                }
                Some(ExpiryChange::Set(at)) => {
                    if at.is_due(now) {
                        hash.remove(field);
                    } else {
                        hash.expire_at(field, at);
                    }

                    touched.push(field.clone());
                }
            }

            Reply::Bulk(value)
        })
        .collect();

    if !touched.is_empty() {
        match change {
            Some(ExpiryChange::Set(at)) if at.is_due(now) => {
                ctx.remove_if_empty(key);
                ctx.log.hdel(key, touched);
            }
            Some(ExpiryChange::Set(at)) => {
                ctx.db.watch_fields(key);
                ctx.log.hexpire_at(key, at, &touched);
            }
            _ => ctx.log.hpersist(key, &touched),
        }
    }

    Ok(Reply::Array(reply))
}

/// `HRANDFIELD key [count [WITHVALUES]]`
fn random_field(ctx: &mut Context, key: &Bytes, options: &[Bytes]) -> Result {
    let (pick, with_values) = match options {
        [] => (Pick::One, false),
        [n] => (Pick::parse(Some(n))?, false),
        [n, word] if word.eq_ignore_ascii_case(b"WITHVALUES") => (Pick::parse(Some(n))?, true),
        _ => return Err(Error::Syntax),
    };
    let seed = ctx.db.rng.draw();
    let picked = match typed!(ctx, key, Hash) {
        Some(hash) => sample(
            hash.len(),
            pick,
            seed,
            |r| hash.random(r),
            |(field, _)| field,
            || hash.iter(),
        ),
        None => Vec::new(),
    };

    if pick == Pick::One {
        return Ok(picked
            .first()
            .map_or(Reply::Null, |(field, _)| Reply::Bulk(field.to_vec())));
    }

    let mut items = Vec::new();
    let mut size = ReplySize::default();

    for (field, value) in picked {
        size.add(field.len() + if with_values { value.len() } else { 0 })?;
        items.push(Reply::Bulk(field.to_vec()));

        if with_values {
            items.push(Reply::Bulk(value.to_vec()));
        }
    }

    Ok(Reply::Array(items))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: HashCmd, args: &[Bytes]) -> Result {
    use HashCmd as C;

    match (command, args) {
        (C::Hset, [_, key, pairs @ ..]) if !pairs.is_empty() && pairs.len() % 2 == 0 => {
            set(ctx, args, key, pairs)
        }
        (C::Hget, [_, key, field]) => Ok(typed!(ctx, key, Hash)
            .and_then(|h| h.get(field))
            .map_or(Reply::Null, |v| Reply::Bulk(v.to_vec()))),
        (C::Hexists, [_, key, field]) => Ok(Reply::Int(
            typed!(ctx, key, Hash)
                .is_some_and(|h| h.contains_key(field))
                .into(),
        )),
        (C::Hdel, [_, key, fields @ ..]) if !fields.is_empty() => delete(ctx, args, key, fields),
        (C::Hlen, [_, key]) => Ok(Reply::count(typed!(ctx, key, Hash).map_or(0, |h| h.len()))),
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
        (C::Hincrby, [_, key, field, by]) => increment(ctx, args, key, field, by),
        (C::Hincrbyfloat, [_, key, field, by]) => increment_float(ctx, key, field, by),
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
        (C::Hsetex, [_, key, rest @ ..]) => set_with_expiry(ctx, key, rest),
        (C::Hgetex, [_, key, rest @ ..]) => get_with_expiry(ctx, key, rest),
        (C::Hrandfield, [_, key, options @ ..]) => random_field(ctx, key, options),
        (C::Hmset, [_, key, pairs @ ..]) if pairs.len() % 2 == 0 => set_all(ctx, args, key, pairs),
        (C::Hgetdel, [_, key, rest @ ..]) => get_delete(ctx, key, rest),
        (C::Hsetnx, [_, key, field, value]) => set_if_absent(ctx, args, key, field, value),
        (C::Hmget, [_, key, fields @ ..]) => get_all_of(ctx, key, fields),
        (C::Hstrlen, [_, key, field]) => Ok(Reply::Int(
            typed!(ctx, key, Hash)
                .and_then(|h| h.get(field))
                .map_or(0, |v| v.len() as i64),
        )),
        (C::Hscan, [_, key, cursor, options @ ..]) => scan(ctx, key, cursor, options),
        _ => Err(Error::Arity),
    }
}

fn set(ctx: &mut Context, args: &[Bytes], key: &Bytes, pairs: &[Bytes]) -> Result {
    let hash = typed_or_insert!(ctx, key, Hash);
    let added = pairs
        .chunks(2)
        .filter(|p| hash.insert(&p[0], &p[1]))
        .count();
    ctx.record(args);
    Ok(Reply::count(added))
}

fn delete(ctx: &mut Context, args: &[Bytes], key: &Bytes, fields: &[Bytes]) -> Result {
    let removed = match typed!(ctx, key, Hash) {
        Some(h) => fields.iter().filter(|f| h.remove(f)).count(),
        None => 0,
    };

    if removed > 0 {
        ctx.remove_if_empty(key);
        ctx.record(args);
    }

    Ok(Reply::count(removed))
}

fn increment(ctx: &mut Context, args: &[Bytes], key: &Bytes, field: &Bytes, by: &[u8]) -> Result {
    let by = parse_int(by)?;

    let current = match typed!(ctx, key, Hash).and_then(|h| h.get(field)) {
        Some(v) => parse_int(v).map_err(|_| Error::Other("ERR hash value is not an integer"))?,
        None => 0,
    };

    let next = current
        .checked_add(by)
        .ok_or(Error::Other("ERR increment or decrement would overflow"))?;
    typed_or_insert!(ctx, key, Hash).update(field, next.to_string().as_bytes());
    ctx.record(args);
    Ok(Reply::Int(next))
}

fn increment_float(ctx: &mut Context, key: &Bytes, field: &Bytes, by: &[u8]) -> Result {
    let by = parse_float(by)?;

    if by.is_infinite() {
        return Err(Error::Other("ERR value is NaN or Infinity"));
    }

    let current = match typed!(ctx, key, Hash).and_then(|h| h.get(field)) {
        Some(v) => parse_float(v).map_err(|_| Error::Other("ERR hash value is not a float"))?,
        None => 0.0,
    };
    let value = float_sum(current, by)?;
    let hash = typed_or_insert!(ctx, key, Hash);
    hash.update(field, &value);
    let expiry = hash.expiry(field);
    ctx.log.hset(key, field, &value);

    // `HSET` drops the expiry on replay, so it is set again.
    if let Some(at) = expiry {
        ctx.log.hexpire_at(key, at, std::slice::from_ref(field));
    }

    Ok(Reply::Bulk(value))
}

fn set_all(ctx: &mut Context, args: &[Bytes], key: &Bytes, pairs: &[Bytes]) -> Result {
    let hash = typed_or_insert!(ctx, key, Hash);

    for pair in pairs.chunks(2) {
        hash.insert(&pair[0], &pair[1]);
    }

    ctx.record(args);
    Ok(Reply::ok())
}

fn get_delete(ctx: &mut Context, key: &Bytes, rest: &[Bytes]) -> Result {
    let fields = field_list(rest)?;
    let mut hash = typed!(ctx, key, Hash);
    let mut gone = Vec::new();
    let reply = fields
        .iter()
        .map(|field| {
            let Some(hash) = hash.as_deref_mut() else {
                return Reply::Null;
            };
            let Some(value) = hash.get(field).map(<[u8]>::to_vec) else {
                return Reply::Null;
            };
            hash.remove(field);
            gone.push(field.clone());
            Reply::Bulk(value)
        })
        .collect();

    if !gone.is_empty() {
        ctx.remove_if_empty(key);
        ctx.log.hdel(key, gone);
    }

    Ok(Reply::Array(reply))
}

fn set_if_absent(
    ctx: &mut Context,
    args: &[Bytes],
    key: &Bytes,
    field: &Bytes,
    value: &Bytes,
) -> Result {
    let hash = typed_or_insert!(ctx, key, Hash);
    let absent = !hash.contains_key(field);

    if absent {
        hash.insert(field, value);
        ctx.record(args);
    }

    Ok(Reply::Int(absent.into()))
}

fn get_all_of(ctx: &mut Context, key: &Bytes, fields: &[Bytes]) -> Result {
    let hash = typed!(ctx, key, Hash);
    let values = fields.iter().map(|f| {
        hash.as_ref()
            .and_then(|h| h.get(f))
            .map_or(Reply::Null, |v| Reply::Bulk(v.to_vec()))
    });
    Ok(Reply::Array(ReplySize::default().gather(values)?))
}

fn scan(ctx: &mut Context, key: &Bytes, cursor: &Bytes, options: &[Bytes]) -> Result {
    let hash = typed!(ctx, key, Hash);
    let options = ScanArgs::wanted(options, hash.is_some());
    Ok(ScanArgs::parse_with(cursor, options, Some(b"NOVALUES"))?
        .run::<Trailing>(|cursor, count, visit| hash.map_or(0, |h| h.scan(cursor, count, visit))))
}
