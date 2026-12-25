//! The shortest command list that recreates a dataset.

use crate::db::{Bytes, Db, Value};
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

/// Keys already expired at `now` are left out. Any later command that touches
/// one is preceded by a `DEL` in the log, so replay agrees.
pub fn snapshot(db: &Db, now: u64) -> Vec<u8> {
    let mut out = Vec::new();

    for (key, object) in db.dict.iter() {
        let expiry = db.expires.peek(key).copied();

        if expiry.is_some_and(|at| at <= now) {
            continue;
        }

        let one = |item: &Bytes| [Some(item.clone()), None];

        match &object.value {
            Value::Str(v) => {
                let mut rest = vec![v.clone()];

                if let Some(at) = expiry {
                    rest.extend([b"PXAT".to_vec(), at.to_string().into_bytes()]);
                }

                command(&mut out, "SET", key, rest);
                continue;
            }
            Value::Memory(m) => {
                for args in crate::command::dump_memory(key, m, now) {
                    resp::encode_command(&args, &mut out);
                }
            }
            Value::Markdown(d) => command(
                &mut out,
                "MD.SET",
                key,
                vec![d.source().as_bytes().to_vec()],
            ),
            Value::Hash(h) => {
                let live = |f: &Bytes| h.expiry(f).is_none_or(|at| at > now);
                batched(
                    &mut out,
                    "HSET",
                    key,
                    h.iter()
                        .filter(|(f, _)| live(f))
                        .map(|(f, v)| [Some(f.clone()), Some(v.clone())]),
                );

                for (field, _) in h.iter().filter(|(f, _)| live(f)) {
                    if let Some(at) = h.expiry(field) {
                        let rest = vec![
                            at.to_string().into_bytes(),
                            b"FIELDS".to_vec(),
                            b"1".to_vec(),
                            field.clone(),
                        ];
                        command(&mut out, "HPEXPIREAT", key, rest);
                    }
                }
            }
            Value::List(l) => batched(&mut out, "RPUSH", key, l.iter().map(one)),
            Value::Set(s) => batched(&mut out, "SADD", key, s.iter().map(one)),
            Value::ZSet(z) => batched(
                &mut out,
                "ZADD",
                key,
                z.iter()
                    .map(|(m, s)| [Some(s.to_string().into_bytes()), Some(m.clone())]),
            ),
        }

        if let Some(at) = expiry {
            command(
                &mut out,
                "PEXPIREAT",
                key,
                vec![at.to_string().into_bytes()],
            );
        }
    }

    out
}
