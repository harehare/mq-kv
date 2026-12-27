//! Looking into how a key is kept. None of this counts as a use of the key, so
//! that asking does not change what is evicted.

use super::table::InspectCmd;
use super::{Context, Error, Result, bulks, parse_int};
use crate::db::{Bytes, Object};
use crate::entry::Entry;
use crate::expiry::Expiries;
use crate::footprint::Samples;
use crate::resp::Reply;

/// The object at `key`, if it is still there, without touching it.
fn peek<'a>(ctx: &'a mut Context, key: &[u8]) -> Option<&'a Object> {
    ctx.expire_if_due(key);
    ctx.db.dict.peek(key)
}

/// `OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ key`
///
/// Both how long and how often a key was used are kept, so both are told,
/// whatever the eviction policy.
fn object(ctx: &mut Context, subcommand: &[u8], rest: &[Bytes]) -> Result {
    let sub = subcommand.to_ascii_uppercase();

    if sub == b"HELP" && rest.is_empty() {
        return Ok(bulks([
            "OBJECT ENCODING|REFCOUNT|IDLETIME|FREQ <key>",
            "OBJECT HELP",
        ]));
    }

    let [key] = rest else {
        return Err(Error::Arity);
    };
    let now = ctx.now;
    let Some(object) = ctx.look(key) else {
        return Ok(Reply::Null);
    };

    Ok(match sub.as_slice() {
        b"ENCODING" => Reply::Bulk(object.value.encoding(key.len()).as_bytes().to_vec()),
        // Values are not shared between keys.
        b"REFCOUNT" => Reply::Int(1),
        b"IDLETIME" => Reply::count(object.access.idle_seconds(now)),
        b"FREQ" => Reply::Int(object.access.frequency(now).into()),
        _ => return Err(Error::Other("ERR unknown subcommand. Try OBJECT HELP.")),
    })
}

/// `MEMORY USAGE key [SAMPLES count]`
fn memory(ctx: &mut Context, subcommand: &[u8], rest: &[Bytes]) -> Result {
    if subcommand.eq_ignore_ascii_case(b"HELP") && rest.is_empty() {
        return Ok(bulks([
            "MEMORY USAGE <key> [SAMPLES <count>]",
            "MEMORY STATS",
            "MEMORY DOCTOR",
            "MEMORY PURGE",
            "MEMORY HELP",
        ]));
    }

    if !subcommand.eq_ignore_ascii_case(b"USAGE") {
        return Err(Error::Other("ERR unknown subcommand. Try MEMORY HELP."));
    }

    let (key, options) = rest.split_first().ok_or(Error::Arity)?;
    let samples = match options {
        [] => Samples::default(),
        [word, count] if word.eq_ignore_ascii_case(b"SAMPLES") => {
            Samples(usize::try_from(parse_int(count)?).map_err(|_| Error::Syntax)?)
        }
        _ => return Err(Error::Syntax),
    };
    let expires = ctx.db.expiry(key).is_some();
    let Some(object) = peek(ctx, key) else {
        return Ok(Reply::Null);
    };
    // The entry with the name and value, its share of a bucket, and what the
    // value holds elsewhere. When it expires is kept apart.
    let slot = size_of::<usize>() + 1;
    let mut size = Entry::<Object>::size_for(key.len()) + slot + object.value.heap_size(samples);

    if expires {
        size += Expiries::SIZE;
    }

    Ok(Reply::count(size))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: InspectCmd, args: &[Bytes]) -> Result {
    match (command, args) {
        (InspectCmd::Object, [_, sub, rest @ ..]) => object(ctx, sub, rest),
        (InspectCmd::MemoryOf, [_, sub, rest @ ..]) => memory(ctx, sub, rest),
        _ => Err(Error::Arity),
    }
}
