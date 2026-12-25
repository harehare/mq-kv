//! Many short byte strings in one allocation, after Valkey's `listpack`.
//!
//! Each item is its length, its bytes and the length of those two together:
//!
//! ```text
//! count | 05 f i e l d 06 | 02 1 7 03 | ...
//! ```
//!
//! The first length of an item leads to the next one, the last to the one before,
//! so that items can be read from either end. Both take one byte up to 127.
//!
//! The allocation is just as large as what it holds, so that a pack is only a
//! pointer and a length, and fits in a value.

use std::fmt;

/// Bytes of the count of items, before the first.
const HEADER: usize = 2;
/// Items below this length have one byte for each of their two lengths.
const SHORT: u8 = 127;
/// The most bytes the two lengths of an item take.
const LENGTHS: usize = 10;

/// Items one after another. An empty pack has no allocation.
#[derive(Clone, Default)]
pub struct Pack(Box<[u8]>);

/// A length in groups of 7 bits, lowest first; the high bit means more follow.
fn varint(mut n: usize) -> ([u8; LENGTHS / 2], usize) {
    let mut out = [0; LENGTHS / 2];
    let mut used = 0;

    loop {
        out[used] = (n & 0x7f) as u8;
        n >>= 7;
        used += 1;

        if n == 0 || used == out.len() {
            return (out, used);
        }

        out[used - 1] |= 0x80;
    }
}

/// Bytes `item` takes with its two lengths.
fn encoded_len(item: &[u8]) -> usize {
    let head = varint(item.len()).1;
    head + item.len() + varint(head + item.len()).1
}

/// Writes `item` and its lengths to `out`, which is `encoded_len` long.
fn encode(item: &[u8], out: &mut [u8]) {
    let (head, head_len) = varint(item.len());
    let (tail, _) = varint(head_len + item.len());
    let (head_at, rest) = out.split_at_mut(head_len);
    let (item_at, tail_at) = rest.split_at_mut(item.len());
    head_at.copy_from_slice(&head[..head_len]);
    item_at.copy_from_slice(item);

    // Backwards, as it is read from its end.
    for (to, byte) in tail_at.iter_mut().rev().zip(tail) {
        *to = byte;
    }
}

/// Reads a `varint`, returning it and how many bytes it took.
fn read_varint<'a>(bytes: impl Iterator<Item = &'a u8>) -> (usize, usize) {
    let (mut n, mut used) = (0, 0);

    for byte in bytes {
        n |= usize::from(byte & 0x7f) << (7 * used);
        used += 1;

        if byte & 0x80 == 0 {
            break;
        }
    }

    (n, used)
}

impl Pack {
    /// Bytes it holds on the heap.
    pub fn heap_size(&self) -> usize {
        self.0.len()
    }

    /// Number of items.
    pub fn len(&self) -> usize {
        match *self.0 {
            [low, high, ..] => usize::from(u16::from_le_bytes([low, high])),
            _ => 0,
        }
    }

    /// Whether there are no items.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes the items take.
    pub fn size(&self) -> usize {
        self.0.len().saturating_sub(HEADER)
    }

    /// Whether `item` can be added without going over `limit` bytes.
    pub fn has_room(&self, item: &[u8], limit: usize) -> bool {
        self.size() + item.len() + LENGTHS <= limit
    }

    /// Adds an item at the end.
    pub fn push_back(&mut self, item: &[u8]) {
        self.insert(self.0.len().max(HEADER), item);
    }

    /// Adds an item before the first.
    pub fn push_front(&mut self, item: &[u8]) {
        self.insert(HEADER, item);
    }

    /// Changes the bytes, leaving an allocation of their new size.
    fn edit<T>(&mut self, change: impl FnOnce(&mut Vec<u8>) -> T) -> T {
        let mut bytes = std::mem::take(&mut self.0).into_vec();
        let out = change(&mut bytes);
        self.0 = bytes.into_boxed_slice();
        out
    }

    /// Adds an item before the one at `at`, a position `entries` gave, returning
    /// where the new one is. Panics at 65,536 items, far more than packs are
    /// filled with.
    pub fn insert(&mut self, at: usize, item: &[u8]) -> usize {
        let size = encoded_len(item);
        let count = u16::try_from(self.len() + 1).expect("fewer items in a pack");

        self.edit(|bytes| {
            let len = bytes.len().max(HEADER);
            bytes.reserve_exact(len + size - bytes.len());
            bytes.resize(len + size, 0);
            bytes[..HEADER].copy_from_slice(&count.to_le_bytes());
            bytes.copy_within(at..len, at + size);
            encode(item, &mut bytes[at..at + size]);
        });
        at
    }

    /// Removes the item at `at`, a position `entries` gave.
    pub fn remove(&mut self, at: usize) {
        let size = self.item_size(at);
        let count = self.len() - 1;

        if count == 0 {
            *self = Self::default();
            return;
        }

        self.edit(|bytes| {
            bytes.drain(at..at + size);
            bytes[..HEADER].copy_from_slice(&(count as u16).to_le_bytes());
        });
    }

    /// Puts `item` in place of the one at `at`.
    pub fn replace(&mut self, at: usize, item: &[u8]) {
        let (len, head) = read_varint(self.0[at..].iter());

        if len == item.len() {
            self.0[at + head..][..len].copy_from_slice(item);
            return;
        }

        // The old one is then right after the new one.
        let new = self.insert(at, item);
        self.remove(new + self.item_size(new));
    }

    /// Bytes from the item at `at` to the next one.
    fn item_size(&self, at: usize) -> usize {
        let (len, head) = read_varint(self.0[at..].iter());
        head + len + varint(head + len).1
    }

    /// The items with their positions, which any change makes stale.
    pub fn entries(&self) -> Entries<'_> {
        Entries {
            bytes: &self.0,
            from: HEADER.min(self.0.len()),
            to: self.0.len(),
        }
    }

    /// The items in order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &[u8]> {
        self.entries().map(|(_, item)| item)
    }

    /// The items two at a time: a name and what belongs to it.
    pub fn pairs(&self) -> Pairs<'_> {
        Pairs(self.entries())
    }

    /// The item with this index and its position, looked for from the nearer end.
    pub fn nth(&self, index: usize) -> Option<(usize, &[u8])> {
        let back = self.len().checked_sub(index + 1)?;

        if index <= back {
            self.entries().nth(index)
        } else {
            self.entries().nth_back(back)
        }
    }

    /// Moves the second half of the items to a new pack.
    pub fn split_half(&mut self) -> Self {
        let keep = self.len() / 2;
        let rest = self.len() - keep;
        let Some((at, _)) = self.nth(keep) else {
            return Self::default();
        };

        if keep == 0 {
            return std::mem::take(self);
        }

        self.edit(|bytes| {
            let mut half = Vec::with_capacity(HEADER + bytes.len() - at);
            half.extend_from_slice(&(rest as u16).to_le_bytes());
            half.extend_from_slice(&bytes[at..]);
            bytes.truncate(at);
            bytes[..HEADER].copy_from_slice(&(keep as u16).to_le_bytes());
            Self(half.into_boxed_slice())
        })
    }
}

/// Items from either end. See `Pack::entries`.
#[derive(Clone)]
pub struct Entries<'a> {
    bytes: &'a [u8],
    from: usize,
    to: usize,
}

impl Entries<'_> {
    /// Goes on from `at`, a position these items have.
    pub fn starting(self, at: usize) -> Self {
        Self { from: at, ..self }
    }
}

impl<'a> Iterator for Entries<'a> {
    type Item = (usize, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let at = self.from;
        let left = self.bytes.get(at..self.to)?;

        // Nearly every item: both lengths take a byte. A search in a pack is
        // mostly this.
        if let [len @ 0..SHORT, rest @ ..] = left {
            let len = usize::from(*len);
            self.from = at + 1 + len + 1;
            return Some((at, rest.get(..len)?));
        }

        if left.is_empty() {
            return None;
        }

        let (len, head) = read_varint(left.iter());
        self.from = at + head + len + varint(head + len).1;
        Some((at, &self.bytes[at + head..][..len]))
    }
}

impl DoubleEndedIterator for Entries<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.from >= self.to {
            return None;
        }

        let (size, tail) = read_varint(self.bytes[..self.to].iter().rev());
        let at = self.to - tail - size;
        let (len, head) = read_varint(self.bytes[at..].iter());
        self.to = at;
        Some((at, &self.bytes[at + head..][..len]))
    }
}

/// Pairs of items from either end. See `Pack::pairs`.
#[derive(Clone)]
pub struct Pairs<'a>(Entries<'a>);

impl<'a> Iterator for Pairs<'a> {
    /// The position of the first of the two, and both.
    type Item = (usize, &'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let (at, first) = self.0.next()?;
        Some((at, first, self.0.next()?.1))
    }
}

impl DoubleEndedIterator for Pairs<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let (_, second) = self.0.next_back()?;
        let (at, first) = self.0.next_back()?;
        Some((at, first, second))
    }
}

/// The items, as a slice of byte strings would print.
impl fmt::Debug for Pack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl<'a> FromIterator<&'a [u8]> for Pack {
    /// Allocates once, however many there are. Panics as `insert` does.
    fn from_iter<I: IntoIterator<Item = &'a [u8]>>(items: I) -> Self {
        let mut bytes = vec![0; HEADER];
        let mut count = 0_usize;

        for item in items {
            let from = bytes.len();
            bytes.resize(from + encoded_len(item), 0);
            encode(item, &mut bytes[from..]);
            count += 1;
        }

        if count == 0 {
            return Self::default();
        }

        let count = u16::try_from(count).expect("fewer items in a pack");
        bytes[..HEADER].copy_from_slice(&count.to_le_bytes());
        Self(bytes.into_boxed_slice())
    }
}
