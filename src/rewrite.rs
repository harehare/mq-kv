//! The shortest command list that recreates a dataset.

use std::borrow::Cow;
use std::ops::Deref;

use crate::resp;
use crate::time::UnixMillis;
use std::collections::BTreeSet;

use crate::command::table::GroupVerb;
use crate::command::{
    claim_command, config_command, encode_in, entries_read, record_command, start_in,
};
use crate::db::{Bytes, Databases, Db, DbIndex, Object, Value};
use crate::stream::{Stream, StreamId};

/// Elements per command, so that no command grows without bound.
const BATCH: usize = 64;

/// Where the commands go, and the database they are for.
pub(crate) struct Sink<'a> {
    out: &'a mut Vec<u8>,
    db: DbIndex,
}

impl<'a> Sink<'a> {
    pub(crate) fn new(out: &'a mut Vec<u8>, db: DbIndex) -> Self {
        Self { out, db }
    }

    fn push(&mut self, args: &[Bytes]) {
        encode_in(self.db, args, self.out);
    }

    /// Adds `name key` followed by the parts of each item, straight from where
    /// they are.
    fn push_items<T, const N: usize>(&mut self, name: &str, key: &[u8], items: &[[T; N]])
    where
        T: Deref<Target = [u8]>,
    {
        start_in(self.db, 2 + items.len() * N, self.out);
        resp::encode_argument(name.as_bytes(), self.out);
        resp::encode_argument(key, self.out);

        for part in items.as_flattened() {
            resp::encode_argument(part, self.out);
        }
    }
}

fn command(out: &mut Sink, name: &str, key: &[u8], rest: Vec<Bytes>) {
    let mut args = vec![name.as_bytes().to_vec(), key.to_vec()];
    args.extend(rest);
    out.push(&args);
}

/// Adds `items` to `key` with as many commands as it takes, `N` arguments for
/// each item.
fn batched<T, const N: usize>(
    out: &mut Sink,
    name: &str,
    key: &[u8],
    mut items: impl Iterator<Item = [T; N]>,
) where
    T: Deref<Target = [u8]>,
{
    let mut batch = Vec::with_capacity(BATCH);

    loop {
        batch.extend(items.by_ref().take(BATCH));

        if batch.is_empty() {
            return;
        }

        out.push_items(name, key, &batch);
        batch.clear();
    }
}

/// Adds what recreates one key. Those already expired at `now` are left out. Any
/// later command that touches one is preceded by a `DEL` in the log, so replay
/// agrees.
pub fn write_entry(
    out: &mut Vec<u8>,
    index: DbIndex,
    db: &Db,
    key: &[u8],
    object: &Object,
    now: u64,
) {
    let expiry = db.expiry(key);

    if expiry.is_some_and(|at| at.is_due(now)) {
        return;
    }

    write_value(&mut Sink::new(out, index), key, &object.value, expiry, now);
}

/// Adds what recreates `value` as `key`, expiring at `expiry`.
pub(crate) fn write_value(
    out: &mut Sink,
    key: &[u8],
    value: &Value,
    expiry: Option<UnixMillis>,
    now: u64,
) {
    match value {
        Value::Str(v) => {
            let mut rest = vec![v.to_vec()];

            if let Some(at) = expiry {
                rest.extend([b"PXAT".to_vec(), at.to_string().into_bytes()]);
            }

            command(out, "SET", key, rest);
            return;
        }
        Value::Stream(stream) => write_stream(out, key, stream),
        Value::Memory(m) => {
            for args in crate::command::dump_memory(key, m, now) {
                out.push(&args);
            }
        }
        Value::Markdown(d) => command(out, "MD.SET", key, vec![d.source().as_bytes().to_vec()]),
        Value::Hash(h) => {
            let live = |f: &[u8]| h.expiry(f).is_none_or(|at| !at.is_due(now));
            batched(
                out,
                "HSET",
                key,
                h.iter().filter(|(f, _)| live(f)).map(|(f, v)| [f, v]),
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
        Value::PathHash(p) => {
            for (path, hash) in p.iter() {
                let mut fields = hash.iter();

                loop {
                    let batch: Vec<_> = fields.by_ref().take(BATCH).collect();

                    if batch.is_empty() {
                        break;
                    }

                    let mut rest = vec![
                        path.to_vec(),
                        b"FIELDS".to_vec(),
                        batch.len().to_string().into_bytes(),
                    ];
                    rest.extend(batch.iter().flat_map(|(f, v)| [f.to_vec(), v.to_vec()]));
                    command(out, "PHSET", key, rest);
                }
            }
        }
        Value::List(l) => batched(out, "RPUSH", key, l.iter().map(|item| [item])),
        Value::Set(s) => batched(out, "SADD", key, s.iter().map(|m| [m])),
        Value::ZSet(z) => batched(
            out,
            "ZADD",
            key,
            z.iter().map(|(member, score)| {
                let score = Cow::Owned(score.to_string().into_bytes());
                [score, Cow::Borrowed(member)]
            }),
        ),
    }

    if let Some(at) = expiry {
        command(out, "PEXPIREAT", key, vec![at.to_string().into_bytes()]);
    }
}

/// Adds what recreates a stream, its groups and its counters.
fn write_stream(out: &mut Sink, key: &[u8], stream: &Stream) {
    let log = &stream.log;
    let text = |id: StreamId| id.to_string().into_bytes();
    // Deleted entries that are still pending: they are added to be claimed, and
    // deleted again.
    let gone: BTreeSet<StreamId> = stream
        .groups
        .values()
        .flat_map(|g| g.pending().keys().copied())
        .filter(|&id| !log.contains(id))
        .collect();
    let mut ids: Vec<StreamId> = log
        .range(StreamId::MIN, StreamId::MAX)
        .map(|(id, _)| id)
        .chain(gone.iter().copied())
        .collect();
    ids.sort_unstable();

    for &id in &ids {
        let mut rest = vec![text(id)];

        match log.get(id) {
            Some(fields) => rest.extend(fields.iter().map(<[u8]>::to_vec)),
            None => rest.extend([b"x".to_vec(), b"y".to_vec()]),
        }

        command(out, "XADD", key, rest);
    }

    // An empty one is made by adding an entry that is cut at once.
    if ids.is_empty() {
        let rest = [&b"MAXLEN"[..], b"0", b"0-1", b"x", b"y"];
        command(out, "XADD", key, rest.map(<[u8]>::to_vec).to_vec());
    }

    let group_command = |out: &mut Sink, verb: GroupVerb, rest: &[&[u8]]| {
        let mut args = vec![
            b"XGROUP".to_vec(),
            verb.name().as_bytes().to_vec(),
            key.to_vec(),
        ];
        args.extend(rest.iter().map(|a| a.to_vec()));
        out.push(&args);
    };

    for (name, group) in &stream.groups {
        let id = text(group.last_delivered);
        let read = entries_read(group.entries_read);
        group_command(out, GroupVerb::Create, &[name, &id, b"ENTRIESREAD", &read]);

        for consumer in group.consumers().keys() {
            group_command(out, GroupVerb::CreateConsumer, &[name, consumer]);
        }

        for (&id, pending) in group.pending().iter() {
            let (consumer, at) = (&pending.consumer, pending.delivered_at);
            let claim = claim_command(key, name, consumer, id, at, pending.deliveries);
            out.push(&claim);
        }
    }

    let gone: Vec<Bytes> = gone.into_iter().map(text).collect();

    for part in gone.chunks(BATCH) {
        command(out, "XDEL", key, part.to_vec());
    }

    if let Some(dedup) = &stream.dedup {
        out.push(&config_command(key, dedup.config()));

        for (pid, iid, id, at) in dedup.records() {
            out.push(&record_command(key, pid, iid, id, at));
        }
    }

    // Last, as the additions and deletions above move the counters.
    let counters = vec![
        text(log.last_id()),
        b"ENTRIESADDED".to_vec(),
        log.added().to_string().into_bytes(),
        b"MAXDELETEDID".to_vec(),
        text(log.max_deleted()),
    ];
    command(out, "XSETID", key, counters);
}

/// All keys of every database, as `write_entry` has them.
pub fn snapshot(dbs: &Databases, now: u64) -> Vec<u8> {
    let mut out = Vec::new();

    for (index, db) in dbs.iter() {
        for (key, object) in db.dict.iter() {
            write_entry(&mut out, index, db, key, object, now);
        }
    }

    out
}
