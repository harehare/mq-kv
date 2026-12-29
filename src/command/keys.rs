use super::table::KeyCmd;
use super::{
    Context, Error, Result, TimeBase, TimeReply, TimeUnit, UnixMillis, check_flush, parse_int,
};
use crate::db::{Bytes, Db, DbIndex, Type, Value};
use crate::glob;
use crate::resp::Reply;

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: KeyCmd, args: &[Bytes]) -> Result {
    match command {
        KeyCmd::Del => del(ctx, args, drop),
        KeyCmd::Unlink => del(ctx, args, crate::lazyfree::free),
        KeyCmd::Exists | KeyCmd::Touch => exists(ctx, args),
        KeyCmd::Type => match args {
            [_, key] => {
                let kind = ctx.look(key).map(|o| o.value.kind().name());
                Ok(Reply::Simple(kind.unwrap_or("none")))
            }
            _ => Err(Error::Arity),
        },
        KeyCmd::Dbsize => Ok(Reply::count(ctx.db.listed_len())),
        KeyCmd::Flushdb | KeyCmd::Flushall => {
            check_flush(args)?;
            ctx.db.clear();
            ctx.record(args);
            Ok(Reply::ok())
        }
        KeyCmd::Keys => match args {
            [_, pattern] => Ok(all_keys(ctx, pattern)),
            _ => Err(Error::Arity),
        },
        KeyCmd::Scan => scan(ctx, args),
        KeyCmd::Rename => rename(ctx, args, Target::Replace),
        KeyCmd::Renamenx => rename(ctx, args, Target::MustBeFree),
        KeyCmd::Expire => expire(ctx, args, TimeUnit::Seconds, TimeBase::Now),
        KeyCmd::Pexpire => expire(ctx, args, TimeUnit::Millis, TimeBase::Now),
        KeyCmd::Expireat => expire(ctx, args, TimeUnit::Seconds, TimeBase::Epoch),
        KeyCmd::Pexpireat => expire(ctx, args, TimeUnit::Millis, TimeBase::Epoch),
        KeyCmd::Ttl => ttl(ctx, args, TimeUnit::Seconds),
        KeyCmd::Pttl => ttl(ctx, args, TimeUnit::Millis),
        KeyCmd::Expiretime => expire_time(ctx, args, TimeUnit::Seconds),
        KeyCmd::Pexpiretime => expire_time(ctx, args, TimeUnit::Millis),
        KeyCmd::Randomkey => Ok(random_key(ctx)),
        KeyCmd::Copy => copy(ctx, args),
        // These take another database, see `databases`, or another server.
        KeyCmd::Move | KeyCmd::Swapdb | KeyCmd::Migrate => {
            Err(Error::Other("ERR command is not allowed here"))
        }
        KeyCmd::Dump => super::dump::dump(ctx, args),
        KeyCmd::Restore => super::dump::restore(ctx, args),
        KeyCmd::Persist => match args {
            [_, key] => {
                ctx.expire_if_due(key);
                let had = ctx.db.persist(key);

                if had {
                    ctx.record(args);
                }

                Ok(Reply::Int(had.into()))
            }
            _ => Err(Error::Arity),
        },
    }
}

fn expire_time(ctx: &mut Context, args: &[Bytes], unit: TimeUnit) -> Result {
    let [_, key] = args else {
        return Err(Error::Arity);
    };

    let reply = if ctx.look(key).is_none() {
        TimeReply::Missing
    } else {
        let at = ctx.db.expiry(key);
        at.map_or(TimeReply::Never, |at| TimeReply::Millis(at.get()))
    };

    Ok(Reply::Int(reply.number(unit)))
}

fn random_key(ctx: &mut Context) -> Reply {
    loop {
        // Or there would be nothing to stop at.
        if ctx.db.listed_len() == 0 {
            return Reply::Null;
        }

        let draw = ctx.db.rng.draw();

        let Some(key) = ctx.db.dict.random(draw).map(<[u8]>::to_vec) else {
            return Reply::Null;
        };

        if !ctx.db.lists(&key) {
            continue;
        }

        // Each expired key found is removed, so this ends.
        ctx.expire_if_due(&key);

        if ctx.db.value(&key).is_some() {
            return Reply::Bulk(key);
        }
    }
}

fn del(ctx: &mut Context, args: &[Bytes], free: fn(Value)) -> Result {
    if args.len() < 2 {
        return Err(Error::Arity);
    }

    // Only the keys that were there are logged, which tells what was removed.
    let mut removed = vec![args[0].clone()];

    for key in &args[1..] {
        ctx.expire_if_due(key);

        if let Some(value) = ctx.db.remove(key) {
            removed.push(key.clone());
            free(value);
        }
    }

    if removed.len() > 1 {
        ctx.record(&removed);
    }

    let removed = removed.len() as i64 - 1;

    Ok(Reply::Int(removed))
}

fn exists(ctx: &mut Context, args: &[Bytes]) -> Result {
    if args.len() < 2 {
        return Err(Error::Arity);
    }

    let found = args[1..].iter().filter(|k| ctx.value(k).is_some()).count();
    Ok(Reply::count(found))
}

fn all_keys(ctx: &Context, pattern: &[u8]) -> Reply {
    let mut keys = Vec::new();
    let mut cursor = 0;

    loop {
        cursor = ctx.db.dict.scan(cursor, |k, _| {
            if glob::matches(pattern, k) && ctx.db.lists(k) && !ctx.db.is_expired(k, ctx.now) {
                keys.push(k.to_vec());
            }
        });

        if cursor == 0 {
            break;
        }
    }

    // A scan during a resize may repeat keys.
    keys.sort_unstable();
    keys.dedup();
    Reply::Array(keys.into_iter().map(Reply::Bulk).collect())
}

/// `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]`
fn scan(ctx: &Context, args: &[Bytes]) -> Result {
    let Some(cursor) = args.get(1) else {
        return Err(Error::Arity);
    };

    let mut cursor: u64 = std::str::from_utf8(cursor)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(Error::Other("ERR invalid cursor"))?;
    let mut pattern = None;
    let mut count = 10;
    let mut wanted = None;

    for option in args[2..].chunks(2) {
        let [name, value] = option else {
            return Err(Error::Syntax);
        };

        if name.eq_ignore_ascii_case(b"MATCH") {
            pattern = Some(value.as_slice());
        } else if name.eq_ignore_ascii_case(b"COUNT") {
            count = match parse_int(value)? {
                n if n > 0 => n as usize,
                _ => return Err(Error::Syntax),
            };
        } else if name.eq_ignore_ascii_case(b"TYPE") {
            wanted = Some(Type::parse(value).ok_or_else(|| {
                let value = String::from_utf8_lossy(value);
                Error::Named(format!("ERR unknown type name '{value}'"))
            })?);
        } else {
            return Err(Error::Syntax);
        }
    }

    // About what is asked for, but not on the word of the client alone.
    let mut keys = Vec::with_capacity(count.min(1024));
    let mut seen = 0;

    // Bounds the work on a sparse table.
    for _ in 0..count.saturating_mul(10) {
        cursor = ctx.db.dict.scan(cursor, |k, object| {
            seen += 1;

            if pattern.is_none_or(|p| glob::matches(p, k))
                && wanted.is_none_or(|t| object.value.kind() == t)
                && ctx.db.lists(k)
                && !ctx.db.is_expired(k, ctx.now)
            {
                keys.push(Reply::Bulk(k.to_vec()));
            }
        });

        if cursor == 0 || seen >= count {
            break;
        }
    }

    Ok(Reply::Array(vec![
        Reply::Bulk(cursor.to_string().into_bytes()),
        Reply::Array(keys),
    ]))
}

/// `COPY source destination [DB 0] [REPLACE]`
/// What `COPY` was asked for.
pub(crate) struct CopyArgs<'a> {
    pub from: &'a Bytes,
    pub to: &'a Bytes,
    pub replace: bool,
    /// The database of the copy, if one was named.
    pub db: Option<DbIndex>,
}

impl<'a> CopyArgs<'a> {
    pub(crate) fn parse(args: &'a [Bytes]) -> std::result::Result<Self, Error> {
        let [_, from, to, options @ ..] = args else {
            return Err(Error::Arity);
        };
        let mut wanted = Self {
            from,
            to,
            replace: false,
            db: None,
        };
        let mut options = options.iter();

        while let Some(option) = options.next() {
            if option.eq_ignore_ascii_case(b"REPLACE") {
                wanted.replace = true;
            } else if option.eq_ignore_ascii_case(b"DB") {
                let n = parse_int(options.next().ok_or(Error::Syntax)?)?;
                let db = DbIndex::new(n).ok_or(Error::Other("ERR DB index is out of range"))?;
                wanted.db = Some(db);
            } else {
                return Err(Error::Syntax);
            }
        }

        Ok(wanted)
    }
}

/// Stores a copy of a value with the expiry of what it was copied from.
pub(crate) fn put(db: &mut Db, key: &[u8], value: Value, expiry: Option<UnixMillis>, now: u64) {
    // A key of its own: how often what was there was used goes with it.
    db.remove(key);
    db.set_until(key, value, expiry, now);
}

/// `COPY` within the database of the context.
fn copy(ctx: &mut Context, args: &[Bytes]) -> Result {
    let wanted = CopyArgs::parse(args)?;

    // Which database this is, only the caller knows.
    if wanted.db.is_some() {
        return Err(Error::Other("ERR COPY with DB is not allowed here"));
    }

    let (from, to) = (wanted.from, wanted.to);

    if from == to {
        return Err(Error::Other(
            "ERR source and destination objects are the same",
        ));
    }

    ctx.expire_if_due(from);
    ctx.expire_if_due(to);

    if !wanted.replace && ctx.db.value(to).is_some() {
        return Ok(Reply::Int(0));
    }

    let Some(value) = ctx.look(from).map(|o| o.value.clone()) else {
        return Ok(Reply::Int(0));
    };
    let expiry = ctx.db.expiry(from);
    put(ctx.db, to, value, expiry, ctx.now);
    ctx.record(args);
    Ok(Reply::Int(1))
}

#[derive(Clone, Copy, PartialEq)]
enum Target {
    Replace,
    MustBeFree,
}

fn rename(ctx: &mut Context, args: &[Bytes], target: Target) -> Result {
    let [_, from, to] = args else {
        return Err(Error::Arity);
    };

    ctx.expire_if_due(from);
    ctx.expire_if_due(to);

    if ctx.db.value(from).is_none() {
        return Err(Error::Other("ERR no such key"));
    }

    let done = match target {
        Target::Replace => Reply::ok(),
        Target::MustBeFree if ctx.db.value(to).is_some() => return Ok(Reply::Int(0)),
        Target::MustBeFree => Reply::Int(1),
    };

    if from != to {
        let at = ctx.db.expiry(from);

        if let Some(value) = ctx.db.remove(from) {
            ctx.db.remove(to);
            ctx.db.set_until(to, value, at, ctx.now);
        }

        ctx.record(args);
    }

    Ok(done)
}

#[derive(Default)]
pub(super) struct ExpireIf {
    missing: bool,
    present: bool,
    later: bool,
    earlier: bool,
}

impl ExpireIf {
    pub(super) fn parse(options: &[Bytes]) -> std::result::Result<Self, Error> {
        let mut wanted = Self::default();

        for option in options {
            match option.to_ascii_uppercase().as_slice() {
                b"NX" => wanted.missing = true,
                b"XX" => wanted.present = true,
                b"GT" => wanted.later = true,
                b"LT" => wanted.earlier = true,
                _ => {
                    let option = String::from_utf8_lossy(option);
                    return Err(Error::Named(format!("ERR Unsupported option {option}")));
                }
            }
        }

        if wanted.missing && (wanted.present || wanted.later || wanted.earlier) {
            return Err(Error::Other(
                "ERR NX and XX, GT or LT options at the same time are not compatible",
            ));
        }

        if wanted.later && wanted.earlier {
            return Err(Error::Other(
                "ERR GT and LT options at the same time are not compatible",
            ));
        }

        Ok(wanted)
    }

    /// No expiry counts as later than any time.
    pub(super) fn allows(&self, old: Option<UnixMillis>, new: UnixMillis) -> bool {
        !(self.missing && old.is_some()
            || self.present && old.is_none()
            || self.later && old.is_none_or(|old| new <= old)
            || self.earlier && old.is_some_and(|old| new >= old))
    }
}

/// `EXPIRE key time [NX|XX|GT|LT]`. The AOF always gets an absolute time.
fn expire(ctx: &mut Context, args: &[Bytes], unit: TimeUnit, base: TimeBase) -> Result {
    let [_, key, time, options @ ..] = args else {
        return Err(Error::Arity);
    };

    let condition = ExpireIf::parse(options)?;
    let amount = parse_int(time)?;
    // Refused when it leaves the range either way: taken for long past, a slip
    // would delete the key.
    let fits = i64::try_from(unit.millis())
        .ok()
        .and_then(|unit| amount.checked_mul(unit))
        .zip(i64::try_from(base.millis(ctx.now)).ok())
        .is_some_and(|(ms, base)| ms.checked_add(base).is_some());
    let at = UnixMillis::resolve(amount, unit, base, ctx.now)
        .filter(|_| fits)
        .ok_or(Error::Other(match (unit, base) {
            (TimeUnit::Seconds, TimeBase::Now) => "ERR invalid expire time in 'expire' command",
            (TimeUnit::Millis, TimeBase::Now) => "ERR invalid expire time in 'pexpire' command",
            (TimeUnit::Seconds, TimeBase::Epoch) => "ERR invalid expire time in 'expireat' command",
            (TimeUnit::Millis, TimeBase::Epoch) => "ERR invalid expire time in 'pexpireat' command",
        }))?;

    if ctx.value(key).is_none() {
        return Ok(Reply::Int(0));
    }

    let old = ctx.db.expiry(key);

    if !condition.allows(old, at) {
        return Ok(Reply::Int(0));
    }

    if at.is_due(ctx.now) {
        ctx.db.remove(key);
        ctx.log.del(key);
    } else {
        ctx.db.expire_at(key, at);
        ctx.log.expire_at(key, at);
    }

    Ok(Reply::Int(1))
}

/// The time left before the key expires.
fn ttl(ctx: &mut Context, args: &[Bytes], unit: TimeUnit) -> Result {
    let [_, key] = args else {
        return Err(Error::Arity);
    };

    let reply = if ctx.look(key).is_none() {
        TimeReply::Missing
    } else {
        let at = ctx.db.expiry(key);
        at.map_or(TimeReply::Never, |at| {
            TimeReply::Millis(at.get().saturating_sub(ctx.now))
        })
    };

    Ok(Reply::Int(reply.number(unit)))
}
