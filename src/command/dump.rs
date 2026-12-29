//! `DUMP` and `RESTORE`. The payload is the commands that recreate the value,
//! as the AOF rewrite writes them, between a mark and a checksum. It is not
//! Valkey's RDB encoding, which `RESTORE` takes too: Valkey cannot restore
//! ours.

use std::cell::RefCell;

use aws_lc_rs::digest;

use super::table::{self, Command, GroupVerb, HashCmd, ListCmd, MarkdownCmd, MemoryCmd};
use super::table::{PathHashCmd, SetCmd, StreamCmd, StringCmd, ZSetCmd};
use super::{Context, Error, GENERIC_EVENT, Log, Result, UnixMillis, parse_int};
use crate::aof::{Sink, write_value};
use crate::db::{Bytes, Db, DbIndex, Value};
use crate::eviction::Access;
use crate::rdb;
use crate::resp::{self, Reply};

const MAGIC: &[u8] = b"MQKV\x01";
const SUM: usize = 20;
const BAD_PAYLOAD: Error = Error::Other("ERR DUMP payload version or checksum are wrong");
const BAD_DATA: Error = Error::Other("ERR Bad data format");

fn checksum(data: &[u8]) -> digest::Digest {
    digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, data)
}

/// `DUMP key`
pub(super) fn dump(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, key] = args else {
        return Err(Error::Arity);
    };
    let now = ctx.now;
    let Some(value) = ctx.value(key) else {
        return Ok(Reply::Null);
    };
    let mut out = MAGIC.to_vec();
    // The key is left empty, as `RESTORE` names it.
    write_value(
        &mut Sink::new(&mut out, DbIndex::FIRST),
        b"",
        value,
        None,
        now,
    );

    if out.len() == MAGIC.len() {
        return Ok(Reply::Null);
    }

    let sum = checksum(&out);
    out.extend_from_slice(sum.as_ref());
    Ok(Reply::Bulk(out))
}

/// Where the key goes in a command of a payload, or `None` if no payload may
/// hold it. Anyone can make a payload, so only what builds one value is let
/// through: anything else would get past access control.
fn key_position(args: &[Bytes]) -> Option<usize> {
    let command = table::lookup(args.first()?)?;

    let position = match command.command {
        Command::String(StringCmd::Set) if args.len() == 3 => 1,
        Command::Hash(HashCmd::Hset | HashCmd::Hpexpireat)
        | Command::PathHash(PathHashCmd::Phset)
        | Command::List(ListCmd::Rpush)
        | Command::Set(SetCmd::Sadd)
        | Command::ZSet(ZSetCmd::Zadd)
        | Command::Stream(
            StreamCmd::Xadd
            | StreamCmd::Xcfgset
            | StreamCmd::Xclaim
            | StreamCmd::Xdel
            | StreamCmd::Xsetid,
        )
        | Command::Markdown(MarkdownCmd::Set)
        | Command::Memory(MemoryCmd::Restore | MemoryCmd::Seq) => 1,
        Command::Stream(StreamCmd::Xgroup) => match GroupVerb::parse(args.get(1)?)? {
            GroupVerb::Create | GroupVerb::CreateConsumer => 2,
            _ => return None,
        },
        _ => return None,
    };

    (command.accepts(args.len()) && args.len() > position).then_some(position)
}

thread_local! {
    /// Where `load` builds values. Empty in between, but kept, as making the
    /// table of all slots takes much longer than most values do.
    static WORKSHOP: RefCell<Db> = RefCell::new(Db::new());
}

/// Builds the value of a payload in a keyspace of its own, so that a bad one
/// changes nothing.
fn load(key: &[u8], payload: &[u8]) -> std::result::Result<Value, Error> {
    WORKSHOP.with_borrow_mut(|db| {
        let built = build(db, key, payload);

        if built.is_err() {
            // What there was of it.
            *db = Db::new();
        }

        built
    })
}

fn build(db: &mut Db, key: &[u8], payload: &[u8]) -> std::result::Result<Value, Error> {
    if !payload.starts_with(MAGIC) {
        return match rdb::restore(db, key, payload) {
            // One with nothing in it makes no key.
            Ok(()) => db.remove(key).ok_or(BAD_DATA),
            Err(rdb::Refused::Payload) => Err(BAD_PAYLOAD),
            Err(rdb::Refused::Data) => Err(BAD_DATA),
        };
    }

    let body = payload.len().checked_sub(SUM).ok_or(BAD_PAYLOAD)?;
    let (body, sum) = payload.split_at(body);

    if checksum(body).as_ref() != sum {
        return Err(BAD_PAYLOAD);
    }

    let mut rest = body.strip_prefix(MAGIC).ok_or(BAD_PAYLOAD)?;
    let mut log = Log::default();
    let mut ctx = Context::replaying(db, &mut log);

    while !rest.is_empty() {
        let Ok(Some((mut args, used))) = resp::parse(rest) else {
            return Err(BAD_DATA);
        };
        rest = &rest[used..];
        let position = key_position(&args).ok_or(BAD_DATA)?;
        args[position] = key.to_vec();
        let command = table::lookup(&args[0]).ok_or(BAD_DATA)?.command;

        if matches!(super::run(&mut ctx, command, &args), Reply::Error(_)) {
            return Err(BAD_DATA);
        }
    }

    db.remove(key).ok_or(BAD_DATA)
}

/// `RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME s] [FREQ n]`
pub(super) fn restore(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, key, ttl, payload, options @ ..] = args else {
        return Err(Error::Arity);
    };
    let (mut replace, mut absolute) = (false, false);
    let (mut idle, mut frequency) = (None, None);
    let mut options = options.iter();

    while let Some(option) = options.next() {
        match option.to_ascii_uppercase().as_slice() {
            b"REPLACE" => replace = true,
            b"ABSTTL" => absolute = true,
            b"IDLETIME" if frequency.is_none() => {
                let seconds = parse_int(options.next().ok_or(Error::Syntax)?)?;
                let seconds = u64::try_from(seconds)
                    .map_err(|_| Error::Other("ERR Invalid IDLETIME value, must be >= 0"))?;
                idle = Some(seconds);
            }
            b"FREQ" if idle.is_none() => {
                let count = parse_int(options.next().ok_or(Error::Syntax)?)?;
                let count = u8::try_from(count)
                    .map_err(|_| Error::Other("ERR Invalid FREQ value, must be >= 0 and <= 255"))?;
                frequency = Some(count);
            }
            _ => return Err(Error::Syntax),
        }
    }

    ctx.expire_if_due(key);

    if !replace && ctx.db.value(key).is_some() {
        return Ok(Reply::Error(
            "BUSYKEY Target key name already exists.".into(),
        ));
    }

    let ttl = u64::try_from(parse_int(ttl)?)
        .map_err(|_| Error::Other("ERR Invalid TTL value, must be >= 0"))?;
    let at = match ttl {
        0 => None,
        ttl => {
            let at = if absolute {
                ttl
            } else {
                ctx.now.saturating_add(ttl)
            };
            Some(UnixMillis::new(at).ok_or(Error::Other("ERR Invalid TTL value, must be >= 0"))?)
        }
    };
    let value = load(key, payload)?;

    // Over before it began.
    if !ctx.is_replaying() && at.is_some_and(|at| at.is_due(ctx.now)) {
        if ctx.db.remove(key).is_some() {
            ctx.log.del(key);
            ctx.log.removed(GENERIC_EVENT, "del", key);
        }

        return Ok(Reply::ok());
    }

    ctx.db.set_until(key, value, at, ctx.now);

    if let Some(object) = ctx.db.dict.get_mut(key) {
        object.access = Access::restored(ctx.now, idle, frequency);
    }

    // With the time itself, as a replay comes later.
    ctx.record(&[
        b"RESTORE".to_vec(),
        key.clone(),
        at.map_or(0, UnixMillis::get).to_string().into_bytes(),
        payload.clone(),
        b"REPLACE".to_vec(),
        b"ABSTTL".to_vec(),
    ]);
    Ok(Reply::ok())
}
