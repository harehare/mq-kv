//! Entries that follow each other, packed into one run of bytes. Most streams
//! add the same fields over and over, so a node keeps the names of its first
//! entry once, and an entry with those names keeps only its values.
//!
//! An entry is: milliseconds since the node's base ID, its sequence number, a
//! flag, and then either a value for each of the node's names, or a count and
//! that many names and values. Numbers and lengths are in groups of 7 bits.

use crate::memory;
use std::fmt;

use super::StreamId;
use crate::pack::Pack;

/// The most entries in one node.
const MAX_ENTRIES: u16 = 100;
/// A node with entries takes no more that would make it longer than this.
const MAX_BYTES: usize = 4096;

/// The entry has the node's names.
const SAME_NAMES: u8 = 0;
/// The entry brings its own.
const OWN_NAMES: u8 = 1;

fn put_number(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }

    out.push(n as u8);
}

/// Takes a number off the front of `bytes`.
fn number(bytes: &mut &[u8]) -> u64 {
    let (mut n, mut shift) = (0, 0);

    while let Some((&byte, rest)) = bytes.split_first() {
        *bytes = rest;
        n |= u64::from(byte & 0x7f) << shift;
        shift += 7;

        if byte < 0x80 {
            break;
        }
    }

    n
}

fn put_item(out: &mut Vec<u8>, item: &[u8]) {
    put_number(out, item.len() as u64);
    out.extend_from_slice(item);
}

/// Takes a length and that many bytes off the front of `bytes`.
fn item<'a>(bytes: &mut &'a [u8]) -> &'a [u8] {
    // Written from a slice, so it fits and is all there.
    let len = number(bytes) as usize;
    let (item, rest) = bytes.split_at(len);
    *bytes = rest;
    item
}

/// The fields and values of one entry.
#[derive(Clone, Copy)]
pub struct Fields<'a> {
    /// The node's names, if the entry has those.
    names: Option<&'a Pack>,
    /// Values only, or names and values.
    body: &'a [u8],
}

impl<'a> Fields<'a> {
    /// Names and values in turn.
    pub fn iter(self) -> impl Iterator<Item = &'a [u8]> {
        let mut names = self.names.map(Pack::iter);
        let mut body = self.body;
        let mut value = None;

        std::iter::from_fn(move || {
            if let Some(value) = value.take() {
                return Some(value);
            }

            if body.is_empty() {
                return None;
            }

            match &mut names {
                Some(names) => {
                    let name = names.next()?;
                    value = Some(item(&mut body));
                    Some(name)
                }
                None => Some(item(&mut body)),
            }
        })
    }
}

impl fmt::Debug for Fields<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

/// One entry, and where it lies in its node.
struct Found<'a> {
    id: StreamId,
    fields: Fields<'a>,
    start: usize,
    end: usize,
}

/// A run of entries. Its key in the stream is its base ID: no entry in it is
/// before that, and all are after those of the nodes before.
#[derive(Clone)]
pub(super) struct Node {
    /// The field names of the first entry it was given.
    names: Pack,
    /// The entries, oldest first, with no room to spare.
    data: Vec<u8>,
    len: u16,
}

impl Node {
    /// A node for entries from one with these names and values on.
    pub(super) fn new(fields: &[&[u8]]) -> Self {
        Self {
            names: fields.iter().step_by(2).copied().collect(),
            data: Vec::new(),
            len: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len.into()
    }

    /// Bytes it holds on the heap.
    pub(super) fn heap_size(&self) -> usize {
        self.names.heap_size() + memory::taken(self.data.capacity())
    }

    /// Adds an entry after the others, unless there is no room for it. `id` is
    /// after all of them and not before `base`. `fields` are names and values
    /// in turn.
    pub(super) fn push(&mut self, base: StreamId, id: StreamId, fields: &[&[u8]]) -> bool {
        if self.len >= MAX_ENTRIES {
            return false;
        }

        let names = fields.iter().step_by(2).copied();
        let same = self.names.iter().eq(names);
        let mut entry = Vec::new();
        put_number(&mut entry, id.ms - base.ms);
        put_number(&mut entry, id.seq);

        let mut body = Vec::new();

        if same {
            entry.push(SAME_NAMES);
            let values = fields.iter().skip(1).step_by(2);
            values.for_each(|value| put_item(&mut body, value));
        } else {
            entry.push(OWN_NAMES);
            fields.iter().for_each(|part| put_item(&mut body, part));
        }

        put_item(&mut entry, &body);

        if self.len > 0 && self.data.len() + entry.len() > MAX_BYTES {
            return false;
        }

        self.data.reserve_exact(entry.len());
        self.data.extend_from_slice(&entry);
        self.len += 1;
        true
    }

    fn found(&self, base: StreamId) -> impl Iterator<Item = Found<'_>> {
        let mut rest = self.data.as_slice();

        std::iter::from_fn(move || {
            if rest.is_empty() {
                return None;
            }

            let start = self.data.len() - rest.len();
            let ms = base.ms + number(&mut rest);
            let seq = number(&mut rest);
            let (&flag, after) = rest.split_first()?;
            rest = after;
            let body = item(&mut rest);
            let names = (flag == SAME_NAMES).then_some(&self.names);

            Some(Found {
                id: StreamId::new(ms, seq),
                fields: Fields { names, body },
                start,
                end: self.data.len() - rest.len(),
            })
        })
    }

    /// The entries, oldest first.
    pub(super) fn entries(&self, base: StreamId) -> impl Iterator<Item = (StreamId, Fields<'_>)> {
        self.found(base).map(|f| (f.id, f.fields))
    }

    /// Removes the entry with this ID; false if there is none.
    pub(super) fn remove(&mut self, base: StreamId, id: StreamId) -> bool {
        let span = self
            .found(base)
            .find(|f| f.id >= id)
            .filter(|f| f.id == id)
            .map(|f| f.start..f.end);
        let Some(span) = span else {
            return false;
        };

        self.data.drain(span);
        self.data.shrink_to_fit();
        self.len -= 1;
        true
    }

    /// Removes the oldest `count` entries.
    pub(super) fn remove_first(&mut self, base: StreamId, count: usize) {
        let mut end = 0;
        let mut removed = 0;

        for found in self.found(base).take(count) {
            end = found.end;
            removed += 1;
        }

        self.data.drain(..end);
        self.data.shrink_to_fit();
        self.len -= removed;
    }
}
