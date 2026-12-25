//! Many short byte strings in one allocation, after Valkey's `listpack`.
//!
//! Each item is its length, its bytes and the length of those two together:
//!
//! ```text
//! 05 f i e l d 06 | 02 1 7 03 | ...
//! ```
//!
//! The first length leads to the next item, the last one to the item before, so
//! that items can be read from either end. Both take one byte up to 127.

/// Bytes a pack grows by while it is small.
const STEP: usize = 16;
/// Below this a pack grows by `STEP`, above it by a share of its size.
const SMALL: usize = 512;
/// Items below this length have one byte for each of their two lengths.
const SHORT: u8 = 127;
/// The most bytes the two lengths of an item take.
const LENGTHS: usize = 10;

/// Items one after another.
#[derive(Clone, Default)]
pub struct Pack {
    bytes: Vec<u8>,
    /// Where the first item is: taking items from the front moves only this.
    start: u32,
    count: u32,
}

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
    /// Number of items.
    pub fn len(&self) -> usize {
        self.count as usize
    }

    /// Whether there are no items.
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Bytes the items take.
    pub fn size(&self) -> usize {
        self.bytes.len() - self.start as usize
    }

    /// Whether `item` can be added without going over `limit` bytes.
    pub fn has_room(&self, item: &[u8], limit: usize) -> bool {
        self.size() + item.len() + LENGTHS <= limit
    }

    /// Adds an item at the end.
    pub fn push_back(&mut self, item: &[u8]) {
        self.insert(self.bytes.len(), item);
    }

    /// Adds an item before the first.
    pub fn push_front(&mut self, item: &[u8]) {
        self.insert(self.start as usize, item);
    }

    /// Adds an item before the one at `at`, a position `entries` gave, returning
    /// where the new one is.
    pub fn insert(&mut self, at: usize, item: &[u8]) -> usize {
        let (head, head_len) = varint(item.len());
        let (tail, tail_len) = varint(head_len + item.len());
        let size = head_len + item.len() + tail_len;
        let from = self.make_room(at, size);
        let (head_at, rest) = self.bytes[from..from + size].split_at_mut(head_len);
        let (item_at, tail_at) = rest.split_at_mut(item.len());
        head_at.copy_from_slice(&head[..head_len]);
        item_at.copy_from_slice(item);

        // Backwards, as it is read from its end.
        for (to, byte) in tail_at.iter_mut().rev().zip(tail) {
            *to = byte;
        }

        self.count += 1;
        from
    }

    /// Opens a gap of `size` bytes before `at`, returning where it is.
    fn make_room(&mut self, at: usize, size: usize) -> usize {
        let start = self.start as usize;

        // What was taken from the front left room there.
        if at == start && start >= size {
            self.start -= size as u32;
            return start - size;
        }

        let at = if start > 0 && self.bytes.len() + size > self.bytes.capacity() {
            self.bytes.drain(..start);
            self.start = 0;
            at - start
        } else {
            at
        };
        let (len, capacity) = (self.bytes.len(), self.bytes.capacity());
        let needed = len + size;

        if needed > capacity {
            let wanted = match needed {
                // The only item, perhaps a large one that nothing will join.
                _ if len == 0 => needed,
                ..=SMALL => needed.next_multiple_of(STEP),
                _ => needed + needed / 4,
            };
            self.bytes.reserve_exact(wanted - len);
        }

        self.bytes.resize(needed, 0);
        self.bytes.copy_within(at..len, at + size);
        at
    }

    /// Removes the item at `at`, a position `entries` gave.
    pub fn remove(&mut self, at: usize) {
        let size = self.item_size(at);

        if at == self.start as usize {
            self.start += size as u32;
        } else {
            self.bytes.copy_within(at + size.., at);
            self.bytes.truncate(self.bytes.len() - size);
        }

        self.count -= 1;

        if self.count == 0 {
            *self = Self::default();
        } else if self.bytes.capacity() > SMALL && self.size() * 4 < self.bytes.capacity() {
            self.bytes.drain(..self.start as usize);
            self.start = 0;
            self.bytes.shrink_to(self.bytes.len() * 2);
        }
    }

    /// Puts `item` in place of the one at `at`.
    pub fn replace(&mut self, at: usize, item: &[u8]) {
        let (len, head) = read_varint(self.bytes[at..].iter());

        if len == item.len() {
            self.bytes[at + head..][..len].copy_from_slice(item);
            return;
        }

        // The old one is then right after the new one.
        let new = self.insert(at, item);
        self.remove(new + self.item_size(new));
    }

    /// Bytes from the item at `at` to the next one.
    fn item_size(&self, at: usize) -> usize {
        let (len, head) = read_varint(self.bytes[at..].iter());
        head + len + varint(head + len).1
    }

    /// The items with their positions, which any change makes stale.
    pub fn entries(&self) -> Entries<'_> {
        Entries {
            bytes: &self.bytes,
            from: self.start as usize,
            to: self.bytes.len(),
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
        let mut half = Self::default();
        let keep = self.len() / 2;

        if let Some((at, _)) = self.nth(keep) {
            half.bytes = self.bytes.split_off(at);
            half.count = self.count - keep as u32;
            self.count = keep as u32;
            self.bytes.shrink_to_fit();
        }

        half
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

impl<'a> FromIterator<&'a [u8]> for Pack {
    fn from_iter<I: IntoIterator<Item = &'a [u8]>>(items: I) -> Self {
        let mut pack = Self::default();
        items.into_iter().for_each(|item| pack.push_back(item));
        pack
    }
}
