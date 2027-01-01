//! Writing the data as an RDB file of Valkey, for moving back to it. What Valkey
//! has no type for is left out and counted.

use std::collections::BTreeMap;

use super::{
    END, EXPIRETIME_MS, HASH, HASH_2, LIST, PATH_HASH, RESIZEDB, SELECTDB, SET, STREAM_LISTPACKS_3,
    STRING, ZSET_2, crc64,
};
use crate::db::{Databases, Type, Value};
use crate::stream::{Stream, StreamId};

/// The first version with expiring hash fields.
const VERSION: &[u8] = b"VALKEY080";

/// As many entries of a stream as Valkey keeps in one node.
const NODE_ENTRIES: usize = 100;

/// What came of a dump.
#[derive(Debug, Default)]
pub struct Dumped {
    /// Keys written.
    pub keys: usize,
    /// Keys left out, by their type.
    pub left_out: BTreeMap<&'static str, usize>,
}

fn length(out: &mut Vec<u8>, n: u64) {
    match n {
        0..64 => out.push(n as u8),
        64..16_384 => out.extend([0x40 | (n >> 8) as u8, n as u8]),
        _ => match u32::try_from(n) {
            Ok(n) => {
                out.push(0x80);
                out.extend(n.to_be_bytes());
            }
            Err(_) => {
                out.push(0x81);
                out.extend(n.to_be_bytes());
            }
        },
    }
}

fn count(out: &mut Vec<u8>, n: usize) {
    length(out, n as u64);
}

fn string(out: &mut Vec<u8>, bytes: &[u8]) {
    count(out, bytes.len());
    out.extend_from_slice(bytes);
}

fn strings<'a>(out: &mut Vec<u8>, all: impl Iterator<Item = &'a [u8]>) {
    let all: Vec<_> = all.collect();
    count(out, all.len());
    all.into_iter().for_each(|one| string(out, one));
}

/// A listpack being filled.
#[derive(Default)]
struct Listpack {
    elements: Vec<u8>,
    count: usize,
}

impl Listpack {
    /// Ends the element that began at `from` with its length, to go backwards by.
    fn end(&mut self, from: usize) {
        let length = self.elements.len() - from;
        let mut shift = 0;

        while length >> (shift + 7) > 0 {
            shift += 7;
        }

        // The most significant part first; those after it are marked.
        self.elements.push((length >> shift) as u8);

        while shift > 0 {
            shift -= 7;
            self.elements.push((length >> shift) as u8 & 0x7f | 0x80);
        }

        self.count += 1;
    }

    fn integer(&mut self, n: i64) {
        let from = self.elements.len();

        match n {
            0..128 => self.elements.push(n as u8),
            _ => {
                self.elements.push(0xf4);
                self.elements.extend(n.to_le_bytes());
            }
        }

        self.end(from);
    }

    fn bytes(&mut self, bytes: &[u8]) {
        let from = self.elements.len();

        match bytes.len() {
            n @ 0..64 => self.elements.push(0x80 | n as u8),
            n @ 64..4096 => self.elements.extend([0xe0 | (n >> 8) as u8, n as u8]),
            n => {
                self.elements.push(0xf0);
                self.elements.extend((n as u32).to_le_bytes());
            }
        }

        self.elements.extend_from_slice(bytes);
        self.end(from);
    }

    fn finish(self) -> Vec<u8> {
        // Its own size, the count and the end.
        let total = 4 + 2 + self.elements.len() + 1;
        let mut out = Vec::with_capacity(total);
        out.extend((total as u32).to_le_bytes());
        out.extend((self.count.min(usize::from(u16::MAX)) as u16).to_le_bytes());
        out.extend(self.elements);
        out.push(0xff);
        out
    }
}

fn raw_id(out: &mut Vec<u8>, id: StreamId) {
    out.extend(id.ms.to_be_bytes());
    out.extend(id.seq.to_be_bytes());
}

fn counted_id(out: &mut Vec<u8>, id: StreamId) {
    length(out, id.ms);
    length(out, id.seq);
}

fn stream(out: &mut Vec<u8>, stream: &Stream) {
    let log = &stream.log;
    let entries: Vec<_> = log.range(StreamId::MIN, StreamId::MAX).collect();
    count(out, entries.len().div_ceil(NODE_ENTRIES));

    for node in entries.chunks(NODE_ENTRIES) {
        let first = node[0].0;
        let mut name = Vec::new();
        raw_id(&mut name, first);
        string(out, &name);
        let mut pack = Listpack::default();
        // How many there are and were deleted, no fields that they share, and
        // the end of this.
        for n in [node.len() as i64, 0, 0, 0] {
            pack.integer(n);
        }

        for (id, fields) in node {
            let fields: Vec<&[u8]> = fields.iter().collect();
            // No flags, then what is added to the ID of the node.
            pack.integer(0);
            pack.integer(id.ms.wrapping_sub(first.ms) as i64);
            pack.integer(id.seq.wrapping_sub(first.seq) as i64);
            pack.integer(fields.len() as i64 / 2);
            fields.iter().for_each(|field| pack.bytes(field));
            // The elements of the entry, to go backwards by.
            pack.integer(fields.len() as i64 + 4);
        }

        string(out, &pack.finish());
    }

    count(out, entries.len());
    counted_id(out, log.last_id());
    counted_id(out, entries.first().map_or(StreamId::MIN, |(id, _)| *id));
    counted_id(out, log.max_deleted());
    length(out, log.added());
    count(out, stream.groups.len());

    for (name, group) in &stream.groups {
        string(out, name);
        counted_id(out, group.last_delivered);
        length(out, group.entries_read.unwrap_or(u64::MAX));
        count(out, group.pending().iter().count());

        for (&id, pending) in group.pending().iter() {
            raw_id(out, id);
            out.extend(pending.delivered_at.to_le_bytes());
            length(out, pending.deliveries);
        }

        count(out, group.consumers().len());

        for (name, consumer) in group.consumers() {
            string(out, name);
            out.extend(consumer.seen_at.to_le_bytes());
            out.extend(consumer.active_at.unwrap_or(u64::MAX).to_le_bytes());
            count(out, consumer.pending().keys().count());
            consumer.pending().keys().for_each(|&id| raw_id(out, id));
        }
    }
}

/// The type and value of a key, or `None` if there is nothing of it to write.
fn value(value: &Value, now: u64) -> Option<(u8, Vec<u8>)> {
    let mut out = Vec::new();

    let kind = match value {
        Value::Str(s) => {
            string(&mut out, s);
            STRING
        }
        Value::List(l) => {
            strings(&mut out, l.iter());
            LIST
        }
        Value::Set(s) => {
            let members: Vec<_> = s.iter().collect();
            strings(&mut out, members.iter().map(AsRef::as_ref));
            SET
        }
        Value::ZSet(z) => {
            count(&mut out, z.len());

            for (member, score) in z.iter() {
                string(&mut out, member);
                out.extend(score.to_le_bytes());
            }

            ZSET_2
        }
        Value::Hash(h) => {
            let fields: Vec<_> = h
                .iter()
                .map(|(field, value)| (field, value, h.expiry(field)))
                .filter(|(_, _, at)| at.is_none_or(|at| !at.is_due(now)))
                .collect();

            if fields.is_empty() {
                return None;
            }

            let expiring = fields.iter().any(|(_, _, at)| at.is_some());
            count(&mut out, fields.len());

            for (field, value, at) in fields {
                string(&mut out, field);
                string(&mut out, value);

                if expiring {
                    out.extend(at.map_or(u64::MAX, |at| at.get()).to_le_bytes());
                }
            }

            if expiring { HASH_2 } else { HASH }
        }
        Value::PathHash(p) => {
            count(&mut out, p.iter().count());

            for (path, hash) in p.iter() {
                string(&mut out, path);
                let fields: Vec<_> = hash.iter().collect();
                count(&mut out, fields.len());

                for (field, value) in fields {
                    string(&mut out, field);
                    string(&mut out, value);
                }
            }

            PATH_HASH
        }
        Value::Stream(s) => {
            stream(&mut out, s);
            STREAM_LISTPACKS_3
        }
        Value::Markdown(_) | Value::Memory(_) => return None,
    };

    Some((kind, out))
}

/// All of `dbs` as a file. Keys whose time has passed at `now` are not in it.
pub fn dump(dbs: &Databases, now: u64) -> (Vec<u8>, Dumped) {
    let mut out = VERSION.to_vec();
    let mut dumped = Dumped::default();

    for (index, db) in dbs.iter() {
        let mut keys = Vec::new();
        let (mut held, mut expiring) = (0, 0);

        for (key, object) in db.dict.iter() {
            let expiry = db.expiry(key);

            if expiry.is_some_and(|at| at.is_due(now)) {
                continue;
            }

            let Some((kind, body)) = value(&object.value, now) else {
                let left = object.value.kind();

                if matches!(left, Type::Markdown | Type::Memory) {
                    *dumped.left_out.entry(left.name()).or_default() += 1;
                }

                continue;
            };

            if let Some(at) = expiry {
                keys.push(EXPIRETIME_MS);
                keys.extend(at.get().to_le_bytes());
                expiring += 1;
            }

            keys.push(kind);
            string(&mut keys, key);
            keys.extend(body);
            held += 1;
        }

        if held == 0 {
            continue;
        }

        out.push(SELECTDB);
        length(&mut out, index.get().into());
        out.push(RESIZEDB);
        count(&mut out, held);
        count(&mut out, expiring);
        out.append(&mut keys);
        dumped.keys += held;
    }

    out.push(END);
    let sum = crc64(&out);
    out.extend(sum.to_le_bytes());
    (out, dumped)
}

#[cfg(test)]
mod tests {
    use super::super::{listpack, load};
    use super::*;

    /// Around where the length of an element, or of what ends it, takes more.
    #[test]
    fn what_is_put_in_a_listpack_is_read_back() {
        let numbers = [0, 127, 128, -1, i64::MIN, i64::MAX];
        let lengths = [0, 63, 64, 125, 126, 127, 128, 4095, 4096, 16_380, 16_384];
        let mut pack = Listpack::default();
        let mut expected = Vec::new();

        for n in numbers {
            pack.integer(n);
            expected.push(n.to_string().into_bytes());
        }

        for length in lengths {
            let bytes = vec![b'x'; length];
            pack.bytes(&bytes);
            expected.push(bytes);
        }

        assert_eq!(listpack(&pack.finish()).unwrap(), expected);
    }

    #[test]
    fn an_empty_data_set_makes_a_file_that_loads() {
        let (file, dumped) = dump(&Databases::default(), 0);
        assert_eq!(dumped.keys, 0);
        assert_eq!(load(&file, 0).unwrap().1.keys, 0);
    }
}
