//! `MEM.*`. Changes are logged as `MEM.RESTORE`, `MEM.TOUCH` and `MEM.DEL`,
//! which carry their own ids and times, so replay needs no clock.

use super::table::MemoryCmd;
use super::{Context, Error, Result, typed};
use crate::db::{Bytes, Value};
use crate::recall::{Entry, MAX_ENTRIES, MAX_TEXT, Memory, NoteId, tokens};
use crate::resp::Reply;
use crate::time::UnixMillis;

const MAX_TAGS: usize = 8;
const DEFAULT_BUDGET: usize = 2000;
const DEFAULT_LIMIT: usize = 20;
const DEFAULT_IMPORTANCE: u8 = 5;

fn text(arg: &[u8]) -> std::result::Result<String, Error> {
    String::from_utf8(arg.to_vec()).map_err(|_| Error::Other("ERR memory commands take UTF-8"))
}

fn note_id(arg: &[u8]) -> std::result::Result<NoteId, Error> {
    number(arg).map(NoteId)
}

fn number(arg: &[u8]) -> std::result::Result<u64, Error> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(Error::NotInteger)
}

/// Seconds, or with an `s`, `m`, `h` or `d` suffix. Returns ms.
fn duration(arg: &[u8]) -> std::result::Result<u64, Error> {
    let invalid = Error::Other("ERR invalid TTL");

    let (digits, unit) = match arg.split_last() {
        Some((b's', rest)) => (rest, 1),
        Some((b'm', rest)) => (rest, 60),
        Some((b'h', rest)) => (rest, 3600),
        Some((b'd', rest)) => (rest, 86_400),
        _ => (arg, 1),
    };

    number(digits)
        .ok()
        .filter(|&n| n > 0)
        .and_then(|n| n.checked_mul(unit * 1000))
        .ok_or(invalid)
}

fn open<'a>(ctx: &'a mut Context, key: &Bytes) -> std::result::Result<&'a mut Memory, Error> {
    if ctx.value(key).is_none() {
        ctx.db.set(key, Value::Memory(Box::default()), ctx.now);
    }

    match ctx.value(key) {
        Some(Value::Memory(m)) => Ok(m),
        _ => Err(Error::WrongType),
    }
}

fn restore_command(key: &[u8], id: NoteId, e: &Entry) -> Vec<Bytes> {
    let mut command = vec![b"MEM.RESTORE".to_vec(), key.to_vec()];
    command.extend(
        [
            id.0,
            e.created,
            e.used,
            u64::from(e.hits),
            u64::from(e.importance),
            e.expires.map_or(0, UnixMillis::get),
        ]
        .map(|n| n.to_string().into_bytes()),
    );
    command.push(e.text.clone().into_bytes());
    command.extend(e.tags.iter().map(|t| t.clone().into_bytes()));
    command
}

/// The commands that recreate `memory` at `key`, leaving out expired notes.
pub(crate) fn dump(key: &[u8], memory: &Memory, now: u64) -> Vec<Vec<Bytes>> {
    let mut commands: Vec<Vec<Bytes>> = memory
        .entries()
        .filter(|(_, e)| e.is_live(now))
        .map(|(id, e)| restore_command(key, id, e))
        .collect();
    if !commands.is_empty() {
        commands.push(vec![
            b"MEM.SEQ".to_vec(),
            key.to_vec(),
            memory.next_id().to_string().into_bytes(),
        ]);
    }

    commands
}

fn drop_if_empty(ctx: &mut Context, key: &[u8]) {
    if ctx.db.value(key).is_some_and(Value::is_empty_collection) {
        ctx.db.remove(key);
        ctx.log.del(key);
    }
}

/// `MEM.ADD key text [IMPORTANCE 1-10] [TTL time] [TAG tag]...`
fn add(ctx: &mut Context, key: &Bytes, body: &[u8], options: &[Bytes]) -> Result {
    let body = text(body)?;

    if body.trim().is_empty() || body.len() > MAX_TEXT {
        return Err(Error::Other("ERR a note is 1 byte to 16 KiB of text"));
    }

    let mut entry = Entry {
        text: body,
        tags: Vec::new(),
        importance: DEFAULT_IMPORTANCE,
        created: ctx.now,
        used: ctx.now,
        hits: 0,
        expires: None,
    };

    for option in options.chunks(2) {
        let [name, value] = option else {
            return Err(Error::Syntax);
        };

        match name.to_ascii_uppercase().as_slice() {
            b"IMPORTANCE" => {
                entry.importance = u8::try_from(number(value)?)
                    .ok()
                    .filter(|n| (1..=10).contains(n))
                    .ok_or(Error::Other("ERR importance is 1 to 10"))?;
            }
            b"TTL" => {
                let at = ctx.now.saturating_add(duration(value)?);
                entry.expires = Some(UnixMillis::saturating(at));
            }
            b"TAG" if entry.tags.len() < MAX_TAGS => entry.tags.push(text(value)?),
            _ => return Err(Error::Syntax),
        }
    }

    let now = ctx.now;
    let memory = open(ctx, key)?;
    memory.purge(now);
    let id = memory.next_id();
    let saved = entry.clone();
    memory.insert(id, entry);
    let forgotten = (memory.len() > MAX_ENTRIES)
        .then(|| memory.weakest(now, id))
        .flatten();
    if let Some(old) = forgotten {
        memory.remove(old);
    }

    ctx.log.mem_restore(|| restore_command(key, id, &saved));

    if let Some(old) = forgotten {
        ctx.log.mem_del(key, old);
    }

    Ok(Reply::count(id.0))
}

/// `MEM.SEARCH key query [BUDGET tokens] [LIMIT n] [TAG tag] [WITHIDS]`
fn search(ctx: &mut Context, key: &Bytes, query: &[u8], options: &[Bytes]) -> Result {
    let query = text(query)?;
    let (mut budget, mut limit, mut tag, mut with_ids) =
        (DEFAULT_BUDGET, DEFAULT_LIMIT, None, false);
    let mut options = options.iter();

    while let Some(option) = options.next() {
        let name = option.to_ascii_uppercase();

        if name == b"WITHIDS" {
            with_ids = true;
            continue;
        }

        let value = options.next().ok_or(Error::Syntax)?;

        match name.as_slice() {
            b"BUDGET" => budget = usize::try_from(number(value)?).map_err(|_| Error::NotInteger)?,
            b"LIMIT" => limit = usize::try_from(number(value)?).map_err(|_| Error::NotInteger)?,
            b"TAG" => tag = Some(text(value)?),
            _ => return Err(Error::Syntax),
        }
    }

    let now = ctx.now;
    let mut found: Vec<(NoteId, String)> = Vec::new();

    if let Some(memory) = typed!(ctx, key, Memory) {
        let mut spent = 0;

        for (id, entry) in memory.search(&query, now) {
            // Any note costs at least two.
            if found.len() >= limit || budget - spent < 2 {
                break;
            }

            if tag.as_ref().is_some_and(|t| !entry.tags.contains(t)) {
                continue;
            }

            // A note too long for what is left does not stop shorter ones.
            let cost = tokens(&entry.text) + 1;

            if spent + cost > budget {
                continue;
            }

            spent += cost;
            found.push((id, entry.text.clone()));
        }

        for (id, _) in &found {
            memory.touch(*id, now);
        }
    }

    if !found.is_empty() {
        ctx.log.mem_touch(key, now, found.iter().map(|(id, _)| *id));
    }

    if with_ids {
        return Ok(Reply::Array(
            found
                .into_iter()
                .map(|(id, body)| {
                    Reply::Array(vec![Reply::count(id.0), Reply::Bulk(body.into_bytes())])
                })
                .collect(),
        ));
    }

    let markdown: String = found
        .iter()
        .map(|(_, body)| format!("- {}\n", body.trim_end().replace('\n', "\n  ")))
        .collect();
    Ok(Reply::Bulk(markdown.into_bytes()))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: MemoryCmd, args: &[Bytes]) -> Result {
    use MemoryCmd as C;

    match (command, args) {
        (C::Add, [_, key, body, options @ ..]) => add(ctx, key, body, options),
        (C::Search, [_, key, query, options @ ..]) => search(ctx, key, query, options),
        (C::Get, [_, key, id]) => {
            let (id, now) = (note_id(id)?, ctx.now);
            Ok(typed!(ctx, key, Memory)
                .and_then(|m| m.get(id))
                .filter(|e| e.is_live(now))
                .map_or(Reply::Null, |e| Reply::Bulk(e.text.clone().into_bytes())))
        }
        (C::Len, [_, key]) => {
            let now = ctx.now;
            Ok(Reply::Int(typed!(ctx, key, Memory).map_or(0, |m| {
                m.entries().filter(|(_, e)| e.is_live(now)).count() as i64
            })))
        }
        (C::Del, [_, key, ids @ ..]) => {
            let ids = ids
                .iter()
                .map(|i| note_id(i))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let removed = typed!(ctx, key, Memory)
                .map_or(0, |m| ids.iter().filter(|&&id| m.remove(id)).count());
            if removed > 0 {
                ctx.record(args);
                drop_if_empty(ctx, key);
            }

            Ok(Reply::count(removed))
        }
        (
            C::Restore,
            [
                _,
                key,
                id,
                created,
                used,
                hits,
                importance,
                expires,
                body,
                tags @ ..,
            ],
        ) => {
            let id = note_id(id)?;
            let entry = Entry {
                created: number(created)?,
                used: number(used)?,
                hits: u32::try_from(number(hits)?).map_err(|_| Error::NotInteger)?,
                importance: u8::try_from(number(importance)?).map_err(|_| Error::NotInteger)?,
                // 0 for never. A log from before may name a later time than
                // there is.
                expires: Some(number(expires)?)
                    .filter(|&at| at > 0)
                    .map(UnixMillis::saturating),
                text: text(body)?,
                tags: tags
                    .iter()
                    .map(|t| text(t))
                    .collect::<std::result::Result<_, _>>()?,
            };

            if entry.text.len() > MAX_TEXT || entry.tags.len() > MAX_TAGS {
                return Err(Error::Other("ERR note is too large"));
            }

            open(ctx, key)?.insert(id, entry);
            ctx.record(args);
            Ok(Reply::ok())
        }
        (C::Touch, [_, key, at, ids @ ..]) => {
            let at = number(at)?;

            if let Some(memory) = typed!(ctx, key, Memory) {
                for id in ids {
                    memory.touch(note_id(id)?, at);
                }

                ctx.record(args);
            }

            Ok(Reply::ok())
        }
        (C::Seq, [_, key, next_id]) => {
            let next_id = note_id(next_id)?;

            if let Some(memory) = typed!(ctx, key, Memory) {
                memory.reserve_ids(next_id);
                ctx.record(args);
            }

            Ok(Reply::ok())
        }
        _ => Err(Error::Arity),
    }
}
