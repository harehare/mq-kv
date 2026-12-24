use super::table::StringCmd;
use super::{Context, Error, Result, TimeBase, TimeUnit, parse_int, range, typed, typed_or_insert};
use crate::db::{Bytes, Value};
use crate::resp::Reply;

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: StringCmd, args: &[Bytes]) -> Result {
    use StringCmd as C;

    match (command, args) {
        (C::Get, [_, key]) => get(ctx, key),
        (C::Set, [_, key, value, options @ ..]) => set(ctx, key, value, options),
        (C::Setnx, [_, key, value]) => {
            let absent = ctx.value(key).is_none();

            if absent {
                ctx.db.set(key.clone(), Value::Str(value.clone()), ctx.now);
                ctx.record(args);
            }

            Ok(Reply::Int(absent.into()))
        }
        (C::Setex, [_, key, time, value]) => set_for(ctx, key, value, time, TimeUnit::Seconds),
        (C::Psetex, [_, key, time, value]) => set_for(ctx, key, value, time, TimeUnit::Millis),
        (C::Getset, [_, key, value]) => {
            let options = SetOptions {
                condition: Condition::Always,
                expiry: Expiry::Clear,
                return_old: true,
            };
            write(ctx, key, value, options)
        }
        (C::Getdel, [_, key]) => get(ctx, key).inspect(|reply| {
            if *reply != Reply::Null {
                ctx.db.remove(key);
                ctx.log.del(key);
            }
        }),
        (C::Getrange, [_, key, start, end]) => {
            let (start, end) = (parse_int(start)?, parse_int(end)?);
            let value = typed!(ctx, key, Str).map_or(&[][..], |v| v.as_slice());

            // Both counted from the end and reversed means empty.
            let (skip, take) = if start < 0 && end < 0 && start > end {
                (0, 0)
            } else {
                let len = value.len() as i64;
                range(start, if end < -len { 0 } else { end }, value.len())
            };

            Ok(Reply::Bulk(value[skip..skip + take].to_vec()))
        }
        (C::Setrange, [_, key, offset, patch]) => setrange(ctx, args, key, offset, patch),
        (C::Mget, [_, keys @ ..]) => Ok(Reply::Array(
            keys.iter()
                .map(|k| match ctx.value(k) {
                    Some(Value::Str(v)) => Reply::Bulk(v.clone()),
                    _ => Reply::Null,
                })
                .collect(),
        )),
        (C::Mset, [_, pairs @ ..]) if pairs.len() % 2 == 0 => {
            for pair in pairs.chunks(2) {
                ctx.db
                    .set(pair[0].clone(), Value::Str(pair[1].clone()), ctx.now);
            }

            ctx.record(args);
            Ok(Reply::ok())
        }
        (C::Msetnx, [_, pairs @ ..]) if pairs.len() % 2 == 0 => {
            if pairs.chunks(2).any(|pair| ctx.value(&pair[0]).is_some()) {
                return Ok(Reply::Int(0));
            }

            for pair in pairs.chunks(2) {
                ctx.db
                    .set(pair[0].clone(), Value::Str(pair[1].clone()), ctx.now);
            }

            ctx.record(args);
            Ok(Reply::Int(1))
        }
        (C::Incr, [_, key]) => add(ctx, args, key, 1),
        (C::Decr, [_, key]) => add(ctx, args, key, -1),
        (C::Incrby, [_, key, by]) => parse_int(by).and_then(|by| add(ctx, args, key, by)),
        (C::Decrby, [_, key, by]) => parse_int(by)
            .and_then(|by| by.checked_neg().ok_or(Error::NotInteger))
            .and_then(|by| add(ctx, args, key, by)),
        (C::Append, [_, key, tail]) => append(ctx, args, key, tail),
        (C::Strlen, [_, key]) => strlen(ctx, key),
        _ => Err(Error::Arity),
    }
}

fn set_for(ctx: &mut Context, key: &Bytes, value: &Bytes, time: &[u8], unit: TimeUnit) -> Result {
    let at = expire_time(parse_int(time)?, unit, TimeBase::Now, ctx.now)?;
    let options = SetOptions {
        condition: Condition::Always,
        expiry: Expiry::At(at),
        return_old: false,
    };
    write(ctx, key, value, options)
}

fn setrange(ctx: &mut Context, args: &[Bytes], key: &Bytes, offset: &[u8], patch: &[u8]) -> Result {
    let offset = usize::try_from(parse_int(offset)?)
        .map_err(|_| Error::Other("ERR offset is out of range"))?;
    let len = typed!(ctx, key, Str).map_or(0, |v| v.len());

    if patch.is_empty() {
        return Ok(Reply::Int(len as i64));
    }

    let end = offset
        .checked_add(patch.len())
        .filter(|&end| end <= crate::resp::MAX_BULK)
        .ok_or(Error::Other("ERR string exceeds maximum allowed size"))?;
    let value = typed_or_insert!(ctx, key, Str);

    if value.len() < end {
        value.resize(end, 0);
    }

    value[offset..end].copy_from_slice(patch);
    let len = value.len();
    ctx.record(args);
    Ok(Reply::Int(len as i64))
}

fn get(ctx: &mut Context, key: &[u8]) -> Result {
    Ok(typed!(ctx, key, Str).map_or(Reply::Null, |v| Reply::Bulk(v.clone())))
}

#[derive(Clone, Copy, PartialEq)]
enum Condition {
    Always,
    IfMissing,
    IfPresent,
}

#[derive(Clone, Copy, PartialEq)]
enum Expiry {
    Clear,
    Keep,
    At(u64),
}

/// `SET key value [NX|XX] [GET] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]`
struct SetOptions {
    condition: Condition,
    expiry: Expiry,
    return_old: bool,
}

impl SetOptions {
    fn parse(options: &[Bytes], now: u64) -> std::result::Result<Self, Error> {
        let mut parsed = Self {
            condition: Condition::Always,
            expiry: Expiry::Clear,
            return_old: false,
        };
        let mut options = options.iter();

        while let Some(option) = options.next() {
            let (unit, base) = match option.to_ascii_uppercase().as_slice() {
                b"NX" => {
                    parsed.set_condition(Condition::IfMissing)?;
                    continue;
                }
                b"XX" => {
                    parsed.set_condition(Condition::IfPresent)?;
                    continue;
                }
                b"GET" => {
                    parsed.return_old = true;
                    continue;
                }
                b"KEEPTTL" => {
                    parsed.set_expiry(Expiry::Keep)?;
                    continue;
                }
                b"EX" => (TimeUnit::Seconds, TimeBase::Now),
                b"PX" => (TimeUnit::Millis, TimeBase::Now),
                b"EXAT" => (TimeUnit::Seconds, TimeBase::Epoch),
                b"PXAT" => (TimeUnit::Millis, TimeBase::Epoch),
                _ => return Err(Error::Syntax),
            };

            let time = parse_int(options.next().ok_or(Error::Syntax)?)?;
            parsed.set_expiry(Expiry::At(expire_time(time, unit, base, now)?))?;
        }

        Ok(parsed)
    }

    fn set_condition(&mut self, condition: Condition) -> std::result::Result<(), Error> {
        if self.condition != Condition::Always && self.condition != condition {
            return Err(Error::Syntax);
        }

        self.condition = condition;
        Ok(())
    }

    fn set_expiry(&mut self, expiry: Expiry) -> std::result::Result<(), Error> {
        let repeated_keep = self.expiry == Expiry::Keep && expiry == Expiry::Keep;

        if self.expiry != Expiry::Clear && !repeated_keep {
            return Err(Error::Syntax);
        }

        self.expiry = expiry;
        Ok(())
    }
}

fn expire_time(
    time: i64,
    unit: TimeUnit,
    base: TimeBase,
    now: u64,
) -> std::result::Result<u64, Error> {
    u64::try_from(time)
        .ok()
        .filter(|&t| t > 0)
        .and_then(|t| t.checked_mul(unit.millis()))
        .and_then(|t| t.checked_add(base.millis(now)))
        .ok_or(Error::Other("ERR invalid expire time in 'set' command"))
}

fn set(ctx: &mut Context, key: &Bytes, value: &Bytes, options: &[Bytes]) -> Result {
    let options = SetOptions::parse(options, ctx.now)?;
    write(ctx, key, value, options)
}

fn write(ctx: &mut Context, key: &Bytes, value: &Bytes, options: SetOptions) -> Result {
    let old = if options.return_old {
        Some(get(ctx, key)?)
    } else {
        None
    };

    let exists = ctx.value(key).is_some();

    let refused = match options.condition {
        Condition::Always => false,
        Condition::IfMissing => exists,
        Condition::IfPresent => !exists,
    };

    if refused {
        return Ok(old.unwrap_or(Reply::Null));
    }

    let expire_at = match options.expiry {
        Expiry::Clear => None,
        Expiry::Keep => ctx.db.expires.peek(key.as_slice()).copied(),
        Expiry::At(at) => Some(at),
    };

    ctx.db.set(key.clone(), Value::Str(value.clone()), ctx.now);

    if let Some(at) = expire_at {
        ctx.db.expires.insert(key.clone(), at);
    }

    ctx.log.set(key, value, expire_at);
    Ok(old.unwrap_or_else(Reply::ok))
}

/// Keeps the key's expiry.
fn add(ctx: &mut Context, args: &[Bytes], key: &Bytes, by: i64) -> Result {
    let (current, exists) = match typed!(ctx, key, Str) {
        Some(v) => (parse_int(v)?, true),
        None => (0, false),
    };

    let next = current
        .checked_add(by)
        .ok_or(Error::Other("ERR increment or decrement would overflow"))?;
    let value = next.to_string().into_bytes();

    match typed!(ctx, key, Str) {
        // In place, keeping the expiry.
        Some(v) if exists => *v = value,
        _ => ctx.db.set(key.clone(), Value::Str(value), ctx.now),
    }

    ctx.record(args);
    Ok(Reply::Int(next))
}

fn append(ctx: &mut Context, args: &[Bytes], key: &Bytes, tail: &[u8]) -> Result {
    let len = match typed!(ctx, key, Str) {
        Some(v) => {
            if v.len() + tail.len() > crate::resp::MAX_BULK {
                return Err(Error::Other("ERR string exceeds maximum allowed size"));
            }

            v.extend_from_slice(tail);
            v.len()
        }
        None => {
            ctx.db.set(key.clone(), Value::Str(tail.to_vec()), ctx.now);
            tail.len()
        }
    };

    ctx.record(args);
    Ok(Reply::Int(len as i64))
}

fn strlen(ctx: &mut Context, key: &[u8]) -> Result {
    Ok(Reply::Int(
        typed!(ctx, key, Str).map_or(0, |v| v.len() as i64),
    ))
}
