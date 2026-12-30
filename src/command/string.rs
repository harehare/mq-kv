use super::table::StringCmd;
use super::{
    Context, Error, ReplySize, Result, TimeBase, TimeUnit, UnixMillis, float_sum, parse_float,
    parse_int, range, typed, typed_or_insert,
};
use super::{increx, lcs};
use crate::db::{Bytes, Value};
use crate::resp::Reply;

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: StringCmd, args: &[Bytes]) -> Result {
    use StringCmd as C;

    match (command, args) {
        (C::Get, [_, key]) => get(ctx, key),
        (C::Lcs, [_, first, second, rest @ ..]) => lcs::execute(ctx, first, second, rest),
        (C::Increx, [_, key, rest @ ..]) => increx::execute(ctx, key, rest),
        (C::Delex, [_, key, condition, value]) => delex(ctx, key, condition, value),
        (C::Set, [_, key, value, options @ ..]) => set(ctx, key, value, options),
        (C::Setnx, [_, key, value]) => {
            let absent = ctx.value(key).is_none();

            if absent {
                ctx.db
                    .set(key, Value::Str(value.as_slice().into()), ctx.now);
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
        (C::Msetex, [_, numkeys, rest @ ..]) => set_many(ctx, numkeys, rest),
        (C::Getrange | C::Substr, [_, key, start, end]) => {
            let (start, end) = (parse_int(start)?, parse_int(end)?);
            let value = typed!(ctx, key, Str).map_or(&[][..], |v| &**v);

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
        (C::Mget, [_, keys @ ..]) => {
            let values = keys.iter().map(|k| match ctx.value(k) {
                Some(Value::Str(v)) => Reply::Bulk(v.to_vec()),
                _ => Reply::Null,
            });
            Ok(Reply::Array(ReplySize::default().gather(values)?))
        }
        (C::Mset, [_, pairs @ ..]) if pairs.len() % 2 == 0 => {
            for pair in pairs.chunks(2) {
                ctx.db
                    .set(&pair[0], Value::Str(pair[1].as_slice().into()), ctx.now);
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
                    .set(&pair[0], Value::Str(pair[1].as_slice().into()), ctx.now);
            }

            ctx.record(args);
            Ok(Reply::Int(1))
        }
        (C::Incr, [_, key]) => add(ctx, args, key, 1),
        (C::Decr, [_, key]) => add(ctx, args, key, -1),
        (C::Incrby, [_, key, by]) => parse_int(by).and_then(|by| add(ctx, args, key, by)),
        (C::Decrby, [_, key, by]) => parse_int(by)
            .and_then(|by| {
                by.checked_neg()
                    .ok_or(Error::Other("ERR decrement would overflow"))
            })
            .and_then(|by| add(ctx, args, key, by)),
        (C::Append, [_, key, tail]) => append(ctx, args, key, tail),
        (C::Strlen, [_, key]) => strlen(ctx, key),
        (C::Getex, [_, key, options @ ..]) => getex(ctx, key, options),
        (C::Delifeq, [_, key, expected]) => delifeq(ctx, key, expected),
        (C::Incrbyfloat, [_, key, by]) => add_float(ctx, key, by),
        _ => Err(Error::Arity),
    }
}

fn set_for(ctx: &mut Context, key: &Bytes, value: &Bytes, time: &[u8], unit: TimeUnit) -> Result {
    let invalid = Error::Other(match unit {
        TimeUnit::Seconds => "ERR invalid expire time in 'setex' command",
        TimeUnit::Millis => "ERR invalid expire time in 'psetex' command",
    });
    let at = expire_time(parse_int(time)?, unit, TimeBase::Now, ctx.now).map_err(|_| invalid)?;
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
        return Ok(Reply::count(len));
    }

    let end = offset
        .checked_add(patch.len())
        .filter(|&end| end <= ctx.db.max_bulk.get())
        .ok_or(Error::Other(
            "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
        ))?;
    let value = typed_or_insert!(ctx, key, Str);

    value.edit(|bytes| {
        if bytes.len() < end {
            bytes.resize(end, 0);
        }

        bytes[offset..end].copy_from_slice(patch);
    });
    let len = value.len();
    ctx.record(args);
    Ok(Reply::count(len))
}

fn get(ctx: &mut Context, key: &[u8]) -> Result {
    Ok(typed!(ctx, key, Str).map_or(Reply::Null, |v| Reply::Bulk(v.to_vec())))
}

/// What `GETEX` and `HGETEX` were asked to do to an expiry.
#[derive(Debug, Clone, Copy)]
pub(super) enum ExpiryChange {
    /// `PERSIST`
    Remove,
    /// `EX`, `PX`, `EXAT` or `PXAT`
    Set(UnixMillis),
}

/// `GETEX key [EX s|PX ms|EXAT s|PXAT ms|PERSIST]`
fn getex(ctx: &mut Context, key: &Bytes, options: &[Bytes]) -> Result {
    let change = match options {
        [] => return get(ctx, key),
        all if all.iter().all(|o| o.eq_ignore_ascii_case(b"PERSIST")) => ExpiryChange::Remove,
        // The same word said again takes over.
        [option, .., time]
            if options.len().is_multiple_of(2)
                && options
                    .chunks(2)
                    .all(|pair| pair[0].eq_ignore_ascii_case(option)) =>
        {
            let (unit, base) = time_option(option).ok_or(Error::Syntax)?;
            let invalid = Error::Other("ERR invalid expire time in 'getex' command");
            let at = expire_time(parse_int(time)?, unit, base, ctx.now).map_err(|_| invalid)?;
            ExpiryChange::Set(at)
        }
        _ => return Err(Error::Syntax),
    };

    let reply = get(ctx, key)?;

    if reply == Reply::Null {
        return Ok(reply);
    }

    match change {
        ExpiryChange::Remove => {
            if ctx.db.persist(key) {
                ctx.log.persist(key);
            }
        }
        ExpiryChange::Set(at) if at.is_due(ctx.now) => {
            ctx.db.remove(key);
            ctx.log.del(key);
        }
        ExpiryChange::Set(at) => {
            ctx.db.expire_at(key, at);
            ctx.log.expire_at(key, at);
        }
    }

    Ok(reply)
}

/// `DELEX key IFEQ|IFNE value`
fn delex(ctx: &mut Context, key: &Bytes, condition: &[u8], value: &[u8]) -> Result {
    let wanted = match condition.to_ascii_uppercase().as_slice() {
        b"IFEQ" => true,
        b"IFNE" => false,
        _ => return Err(Error::Syntax),
    };
    let met = typed!(ctx, key, Str).is_some_and(|v| (**v == *value) == wanted);

    if met {
        ctx.db.remove(key);
        ctx.log.del(key);
    }

    Ok(Reply::Int(met.into()))
}

/// Deletes the key only if it holds `expected`, as for releasing a lock.
fn delifeq(ctx: &mut Context, key: &Bytes, expected: &[u8]) -> Result {
    let equal = typed!(ctx, key, Str).is_some_and(|v| **v == *expected);

    if equal {
        ctx.db.remove(key);
        ctx.log.del(key);
    }

    Ok(Reply::Int(equal.into()))
}

/// Keeps the key's expiry. Logged as the resulting value, so that replaying
/// does not repeat the rounding.
fn add_float(ctx: &mut Context, key: &Bytes, by: &[u8]) -> Result {
    // The type of the key is told before what is wrong with the increment.
    typed!(ctx, key, Str);
    let by = parse_float(by)?;
    let current = match typed!(ctx, key, Str) {
        Some(v) => parse_float(v)?,
        None => 0.0,
    };
    let value = float_sum(current, by)?;

    match typed!(ctx, key, Str) {
        Some(v) => *v = value.as_slice().into(),
        None => ctx
            .db
            .set(key, Value::Str(value.as_slice().into()), ctx.now),
    }

    let expire_at = ctx.db.expiry(key);
    ctx.log.set(key, &value, expire_at);
    Ok(Reply::Bulk(value))
}

#[derive(PartialEq)]
enum Condition {
    Always,
    IfMissing,
    IfPresent,
    IfEqual(Bytes),
    /// Also if it is missing.
    IfDifferent(Bytes),
}

#[derive(Clone, Copy, PartialEq)]
enum Expiry {
    Clear,
    Keep,
    At(UnixMillis),
}

/// `SET key value [NX|XX|IFEQ old|IFNE old] [GET] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]`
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
        // The last word that gave a time: said again, it takes over.
        let mut timed: Option<&Bytes> = None;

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
                b"IFEQ" if !matches!(parsed.condition, Condition::IfEqual(_)) => {
                    let expected = options.next().ok_or(Error::Syntax)?;
                    parsed.set_condition(Condition::IfEqual(expected.clone()))?;
                    continue;
                }
                b"IFNE" if parsed.condition == Condition::Always => {
                    let unwanted = options.next().ok_or(Error::Syntax)?;
                    parsed.set_condition(Condition::IfDifferent(unwanted.clone()))?;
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
                _ => time_option(option).ok_or(Error::Syntax)?,
            };

            let time = parse_int(options.next().ok_or(Error::Syntax)?)?;

            if timed.is_some_and(|word| word.eq_ignore_ascii_case(option)) {
                parsed.expiry = Expiry::Clear;
            }

            timed = Some(option);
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

/// The unit and base of `EX`, `PX`, `EXAT` or `PXAT`.
pub(super) fn time_option(name: &[u8]) -> Option<(TimeUnit, TimeBase)> {
    Some(match name.to_ascii_uppercase().as_slice() {
        b"EX" => (TimeUnit::Seconds, TimeBase::Now),
        b"PX" => (TimeUnit::Millis, TimeBase::Now),
        b"EXAT" => (TimeUnit::Seconds, TimeBase::Epoch),
        b"PXAT" => (TimeUnit::Millis, TimeBase::Epoch),
        _ => return None,
    })
}

fn expire_time(
    time: i64,
    unit: TimeUnit,
    base: TimeBase,
    now: u64,
) -> std::result::Result<UnixMillis, Error> {
    Some(time)
        .filter(|&t| t > 0)
        .and_then(|t| UnixMillis::resolve(t, unit, base, now))
        .ok_or(Error::Other("ERR invalid expire time in 'set' command"))
}

/// `MSETEX numkeys key value... [NX|XX] [EX s|PX ms|EXAT s|PXAT ms|KEEPTTL]`.
/// All are set, or with a condition that fails, none.
fn set_many(ctx: &mut Context, numkeys: &[u8], rest: &[Bytes]) -> Result {
    let count = usize::try_from(parse_int(numkeys)?)
        .ok()
        .filter(|&n| n > 0)
        .ok_or(Error::Other("ERR invalid numkeys value"))?;
    let length = count
        .checked_mul(2)
        .filter(|&n| n <= rest.len())
        .ok_or(Error::Other("ERR wrong number of key-value pairs"))?;
    let (pairs, options) = rest.split_at(length);
    let options = SetOptions::parse(options, ctx.now)?;

    if options.return_old
        || matches!(
            options.condition,
            Condition::IfEqual(_) | Condition::IfDifferent(_)
        )
    {
        return Err(Error::Syntax);
    }

    for pair in pairs.chunks(2) {
        let exists = ctx.value(&pair[0]).is_some();

        if (options.condition == Condition::IfMissing && exists)
            || (options.condition == Condition::IfPresent && !exists)
        {
            return Ok(Reply::Int(0));
        }
    }

    for pair in pairs.chunks(2) {
        // Each is logged as the `SET` it amounts to.
        let each = SetOptions {
            condition: Condition::Always,
            expiry: options.expiry,
            return_old: false,
        };
        write(ctx, &pair[0], &pair[1], each)?;
    }

    Ok(Reply::Int(1))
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

    // Looked up no more than is needed, as nearly every `SET` has no condition.
    let mut exists = || match &old {
        Some(old) => *old != Reply::Null,
        None => ctx.value(key).is_some(),
    };

    let refused = match &options.condition {
        Condition::Always => {
            ctx.expire_if_due(key);
            false
        }
        Condition::IfMissing => exists(),
        Condition::IfPresent => !exists(),
        Condition::IfEqual(expected) => match &old {
            Some(old) => !matches!(old, Reply::Bulk(v) if *v == **expected),
            None => typed!(ctx, key, Str).is_none_or(|v| **v != **expected),
        },
        Condition::IfDifferent(unwanted) => match &old {
            Some(old) => matches!(old, Reply::Bulk(v) if *v == **unwanted),
            None => typed!(ctx, key, Str).is_some_and(|v| **v == **unwanted),
        },
    };

    if refused {
        return Ok(old.unwrap_or(Reply::Null));
    }

    let expire_at = match options.expiry {
        Expiry::Clear => None,
        Expiry::Keep => ctx.db.expiry(key),
        Expiry::At(at) => Some(at),
    };

    let text = Value::Str(value.as_slice().into());
    ctx.db.set_until(key, text, expire_at, ctx.now);

    ctx.log.set(key, value, expire_at);
    Ok(old.unwrap_or_else(Reply::ok))
}

/// Keeps the key's expiry.
fn add(ctx: &mut Context, args: &[Bytes], key: &Bytes, by: i64) -> Result {
    let sum = |current: i64| {
        current
            .checked_add(by)
            .ok_or(Error::Other("ERR increment or decrement would overflow"))
    };

    // Changed in place, so that the key is looked up once and keeps its expiry.
    let next = match typed!(ctx, key, Str) {
        Some(value) => {
            let next = sum(parse_int(value)?)?;
            *value = next.to_string().as_bytes().into();
            next
        }
        None => {
            let next = sum(0)?;
            let value = Value::Str(next.to_string().as_bytes().into());
            ctx.db.set(key, value, ctx.now);
            next
        }
    };

    ctx.record(args);
    Ok(Reply::Int(next))
}

fn append(ctx: &mut Context, args: &[Bytes], key: &Bytes, tail: &[u8]) -> Result {
    let max_bulk = ctx.db.max_bulk.get();
    let len = match typed!(ctx, key, Str) {
        Some(v) => {
            if v.len() + tail.len() > max_bulk {
                return Err(Error::Other(
                    "ERR string exceeds maximum allowed size (proto-max-bulk-len)",
                ));
            }

            v.edit(|bytes| bytes.extend_from_slice(tail));
            v.len()
        }
        None => {
            ctx.db.set(key, Value::Str(tail.into()), ctx.now);
            tail.len()
        }
    };

    ctx.record(args);
    Ok(Reply::count(len))
}

fn strlen(ctx: &mut Context, key: &[u8]) -> Result {
    Ok(Reply::count(typed!(ctx, key, Str).map_or(0, |v| v.len())))
}
