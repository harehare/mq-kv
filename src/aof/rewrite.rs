//! The shortest command list that recreates a dataset.

use crate::db::{Bytes, Db, Object, Value};
use crate::resp;

/// Elements per command, so that no command grows without bound.
const BATCH: usize = 64;

fn command(out: &mut Vec<u8>, name: &str, key: &[u8], rest: Vec<Bytes>) {
    let mut args = vec![name.as_bytes().to_vec(), key.to_vec()];
    args.extend(rest);
    resp::encode_command(&args, out);
}

fn batched<I>(out: &mut Vec<u8>, name: &str, key: &[u8], mut items: I)
where
    I: Iterator<Item = [Option<Bytes>; 2]>,
{
    loop {
        let batch: Vec<Bytes> = items.by_ref().take(BATCH).flatten().flatten().collect();

        if batch.is_empty() {
            return;
        }

        command(out, name, key, batch);
    }
}

/// Adds what recreates one key. Those already expired at `now` are left out. Any
/// later command that touches one is preceded by a `DEL` in the log, so replay
/// agrees.
pub fn write_entry(out: &mut Vec<u8>, db: &Db, key: &[u8], object: &Object, now: u64) {
    let expiry = db.expires.peek(key).copied();

    if expiry.is_some_and(|at| at <= now) {
        return;
    }

    let one = |item: &[u8]| [Some(item.to_vec()), None];

    match &object.value {
        Value::Str(v) => {
            let mut rest = vec![v.to_vec()];

            if let Some(at) = expiry {
                rest.extend([b"PXAT".to_vec(), at.to_string().into_bytes()]);
            }

            command(out, "SET", key, rest);
            return;
        }
        Value::Memory(m) => {
            for args in crate::command::dump_memory(key, m, now) {
                resp::encode_command(&args, out);
            }
        }
        Value::Markdown(d) => command(out, "MD.SET", key, vec![d.source().as_bytes().to_vec()]),
        Value::Hash(h) => {
            let live = |f: &[u8]| h.expiry(f).is_none_or(|at| at > now);
            batched(
                out,
                "HSET",
                key,
                h.iter()
                    .filter(|(f, _)| live(f))
                    .map(|(f, v)| [Some(f.to_vec()), Some(v.to_vec())]),
            );

            for (field, _) in h.iter().filter(|(f, _)| live(f)) {
                if let Some(at) = h.expiry(field) {
                    let rest = vec![
                        at.to_string().into_bytes(),
                        b"FIELDS".to_vec(),
                        b"1".to_vec(),
                        field.to_vec(),
                    ];
                    command(out, "HPEXPIREAT", key, rest);
                }
            }
        }
        Value::List(l) => batched(out, "RPUSH", key, l.iter().map(one)),
        Value::Set(s) => batched(out, "SADD", key, s.iter().map(one)),
        Value::ZSet(z) => batched(
            out,
            "ZADD",
            key,
            z.iter()
                .map(|(m, s)| [Some(s.to_string().into_bytes()), Some(m.to_vec())]),
        ),
    }

    if let Some(at) = expiry {
        command(out, "PEXPIREAT", key, vec![at.to_string().into_bytes()]);
    }
}

/// All keys, as `write_entry` has them.
pub fn snapshot(db: &Db, now: u64) -> Vec<u8> {
    let mut out = Vec::new();

    for (key, object) in db.dict.iter() {
        write_entry(&mut out, db, key, object, now);
    }

    out
}
