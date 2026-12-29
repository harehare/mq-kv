//! Hash table with incremental rehashing, in buckets of one cache line, after
//! Valkey's `hashtable`.

use crate::footprint::Samples;
use crate::memory;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::iter;
use std::sync::LazyLock;
use std::time::Duration;

use crate::time::Instant;

use crate::entry::{Entry, Husk, Trail, Trailing};
use crate::prefetch::prefetch;

/// Entries that fit a bucket itself.
const WAYS: usize = 6;
/// Grow when buckets hold this many entries on average.
const FILL: usize = 5;
/// Shrink when fewer than 1 in `MIN_FILL` of that would be held.
const MIN_FILL: usize = 8;
/// Buckets looked at per sample asked for by `MEMORY USAGE`.
const BUCKETS_PER_SAMPLE: usize = 64;
/// Empty buckets one rehash step may skip, per bucket it moves.
const EMPTY_VISITS: usize = 10;

/// Drawn once and used by every table: a small one would take twice the memory
/// with a key of its own.
static HASHER: LazyLock<RandomState> = LazyLock::new(RandomState::new);

/// What `key` hashes to in every table, until the process ends.
///
/// Unlike `hash_one`, leaves out the length, which only matters between the parts
/// of a longer key.
pub fn hash(key: &[u8]) -> u64 {
    let mut hasher = HASHER.build_hasher();
    hasher.write(key);
    hasher.finish()
}

/// Part of a hash, kept beside each entry so that most other keys are passed
/// over without reading them. Taken from the end the bucket index does not use.
fn tag(hash: u64) -> u8 {
    (hash >> 56) as u8
}

/// One cache line: the tags, the entries and a bucket for what did not fit.
#[derive(Clone)]
#[repr(align(64))]
struct Bucket<V> {
    tags: [u8; WAYS],
    entries: [Option<Entry<V>>; WAYS],
    next: Option<Box<Bucket<V>>>,
}

impl<V> Default for Bucket<V> {
    fn default() -> Self {
        Self {
            tags: [0; WAYS],
            entries: [const { None }; WAYS],
            next: None,
        }
    }
}

impl<V: Trail> Bucket<V> {
    fn chain(&self) -> impl Iterator<Item = &Self> {
        iter::successors(Some(self), |bucket| bucket.next.as_deref())
    }

    fn entries(&self) -> impl Iterator<Item = &Entry<V>> {
        self.chain()
            .flat_map(|bucket| bucket.entries.iter().flatten())
    }

    fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.entries().map(|entry| (entry.name(), entry.value()))
    }

    fn is_empty(&self) -> bool {
        self.next.is_none() && self.entries.iter().all(Option::is_none)
    }

    /// Where `key` is in this bucket, not looking further.
    fn position(&self, tag: u8, key: &[u8]) -> Option<usize> {
        (0..WAYS).find(|&i| {
            self.tags[i] == tag
                && self.entries[i]
                    .as_ref()
                    .is_some_and(|entry| entry.name() == key)
        })
    }

    fn find(&self, tag: u8, key: &[u8]) -> Option<&Entry<V>> {
        self.chain()
            .find_map(|bucket| bucket.entries[bucket.position(tag, key)?].as_ref())
    }

    fn find_mut(&mut self, tag: u8, key: &[u8]) -> Option<&mut Entry<V>> {
        match self.position(tag, key) {
            Some(i) => self.entries[i].as_mut(),
            None => self.next.as_mut()?.find_mut(tag, key),
        }
    }

    /// Adds an entry whose key is not there.
    fn push(&mut self, tag: u8, entry: Entry<V>) {
        match self.entries.iter().position(Option::is_none) {
            Some(i) => {
                self.tags[i] = tag;
                self.entries[i] = Some(entry);
            }
            None => self.next.get_or_insert_default().push(tag, entry),
        }
    }

    fn take(&mut self, tag: u8, key: &[u8]) -> Option<Entry<V>> {
        if let Some(i) = self.position(tag, key) {
            return self.entries[i].take();
        }

        let next = self.next.as_mut()?;
        let taken = next.take(tag, key)?;

        // Unlinks a bucket that has nothing left.
        if next.entries.iter().all(Option::is_none) {
            self.next = next.next.take();
        }

        Some(taken)
    }
}

/// What `Dict::repack` moved things out of, freed when dropped.
pub struct Leftovers<V> {
    entries: Vec<Husk>,
    tables: Vec<Box<[Bucket<V>]>>,
    values: Vec<V>,
}

impl<V> Default for Leftovers<V> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            tables: Vec::new(),
            values: Vec::new(),
        }
    }
}

/// A hash table that resizes a few buckets at a time.
#[derive(Clone)]
pub struct Dict<V> {
    /// None until the first insert.
    table: Box<[Bucket<V>]>,
    /// Entries in `table`.
    used: usize,
    /// Apart, as few tables are being resized at any time.
    moving: Option<Box<Moving<V>>>,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<Dict<u64>>() == 32);

/// A resize under way.
#[derive(Clone)]
struct Moving<V> {
    /// Never without buckets.
    to: Box<[Bucket<V>]>,
    /// Entries in `to`.
    used: usize,
    /// Next bucket of the old table to move.
    next: usize,
}

fn buckets<V>(size: usize) -> Box<[Bucket<V>]> {
    iter::repeat_with(Bucket::default).take(size).collect()
}

/// Which of `size` buckets a hash belongs to.
fn index(hash: u64, size: usize) -> usize {
    hash as usize & (size - 1)
}

/// How many entries `size` buckets take before there are to be more.
fn limit(size: usize) -> usize {
    // A lone bucket is filled up: it cannot be crowded by chance.
    if size == 1 { WAYS } else { size * FILL }
}

impl<V: Trail> Default for Dict<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V: Trail> Dict<V> {
    /// Bytes it holds on the heap, with what `held` says each value holds.
    pub fn heap_size(&self, samples: Samples, held: impl Fn(&V) -> usize) -> usize {
        let buckets: usize = self
            .tables()
            .map(|table| {
                // Counting what overflows takes reading a bucket, so a large
                // table is judged from some of them.
                let looked = match samples.0 {
                    0 => table.len(),
                    n => table.len().min(n.saturating_mul(BUCKETS_PER_SAMPLE)),
                };
                let overflow = table.iter().take(looked).flat_map(|bucket| {
                    iter::successors(bucket.next.as_deref(), |b| b.next.as_deref())
                });
                let overflow = overflow.count() * table.len() / looked.max(1);
                (table.len() + overflow) * size_of::<Bucket<V>>()
            })
            .sum();
        let entries = self.iter().map(|(name, value)| {
            let size = Entry::<V>::size_for(name.len() + value.trailing());
            memory::taken(size) + held(value)
        });
        buckets + samples.total(self.len(), entries)
    }

    /// An empty table, which holds nothing on the heap.
    pub fn new() -> Self {
        Self {
            table: Box::default(),
            used: 0,
            moving: None,
        }
    }

    /// The old and the new table, those that have buckets.
    fn tables(&self) -> impl Iterator<Item = &[Bucket<V>]> {
        let new = self.moving.as_deref().map(|moving| &*moving.to);
        iter::once(&*self.table)
            .chain(new)
            .filter(|table| !table.is_empty())
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.used + self.moving.as_ref().map_or(0, |moving| moving.used)
    }

    /// Whether there are no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether entries are still being moved to a new table.
    pub fn is_rehashing(&self) -> bool {
        self.moving.is_some()
    }

    /// Bucket count of the table being filled.
    pub fn capacity(&self) -> usize {
        self.moving
            .as_ref()
            .map_or(self.table.len(), |moving| moving.to.len())
    }

    /// Moves all it holds to new allocations, leaving the old ones in `old`.
    /// `renew` makes the copy of a value, if what that holds is to move as well.
    pub fn repack(&mut self, mut renew: impl FnMut(&V) -> Option<V>, old: &mut Leftovers<V>) {
        let new = self.moving.as_mut().map(|moving| &mut moving.to);

        for table in iter::once(&mut self.table).chain(new) {
            let buckets = table.iter_mut().map(std::mem::take).collect();
            old.tables.push(std::mem::replace(table, buckets));

            for mut bucket in table {
                loop {
                    for entry in bucket.entries.iter_mut().flatten() {
                        old.entries.push(entry.relocate());
                        let value = entry.value_mut();

                        if let Some(new) = renew(value) {
                            old.values.push(std::mem::replace(value, new));
                        }
                    }

                    let Some(next) = &mut bucket.next else {
                        break;
                    };
                    bucket = next;
                }
            }
        }
    }

    /// The buckets that may hold something: those already moved are empty.
    fn live(&self) -> (&[Bucket<V>], &[Bucket<V>]) {
        match &self.moving {
            Some(moving) => (&self.table[moving.next..], &moving.to),
            None => (&self.table, &[]),
        }
    }

    /// Some key, picked by `random`. Not uniform across buckets.
    pub fn random(&self, mut random: u64) -> Option<&[u8]> {
        if self.is_empty() {
            return None;
        }

        let (old, new) = self.live();
        let count = (old.len() + new.len()) as u64;

        loop {
            let i = (random % count) as usize;
            let bucket = old.get(i).unwrap_or_else(|| &new[i - old.len()]);

            random = random.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29) ^ 1;
            let held = bucket.iter().count() as u64;

            if held > 0 {
                let nth = (random % held) as usize;
                return bucket.iter().nth(nth).map(|(key, _)| key);
            }
        }
    }

    /// Like `random`, with each key as likely as any other, which takes more
    /// tries: for replies, where `random` is near enough to choose what to evict.
    pub fn fair_random(&self, random: u64) -> Option<(&[u8], &V)> {
        self.fair_random_entry(random)
            .map(|entry| (entry.name(), entry.value()))
    }

    /// Like `fair_random`, for the entry.
    pub fn fair_random_entry(&self, mut random: u64) -> Option<&Entry<V>> {
        // Places tried in a bucket, more than most hold.
        const PLACES: usize = 2 * WAYS;

        if self.is_empty() {
            return None;
        }

        let (old, new) = self.live();
        let count = (old.len() + new.len()) as u64;
        let mut draw = move || {
            random = random.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29) ^ 1;
            random
        };

        loop {
            let i = (draw() % count) as usize;
            let bucket = old.get(i).unwrap_or_else(|| &new[i - old.len()]);

            // A place that holds nothing starts over: taking any entry of the
            // bucket would favor those in buckets that hold few.
            let places = bucket.entries().count().max(PLACES) as u64;

            if let Some(entry) = bucket.entries().nth((draw() % places) as usize) {
                return Some(entry);
            }
        }
    }

    /// Up to `many` entries that lie next to each other, from a place picked by
    /// `random` on: much less to load than as many from all over.
    pub fn neighbors(&self, random: u64, many: usize) -> impl Iterator<Item = (&[u8], &V)> {
        let (old, new) = self.live();
        let count = old.len() + new.len();
        let start = random.checked_rem(count as u64).unwrap_or(0) as usize;
        let bucket = move |i| old.get(i).unwrap_or_else(|| &new[i - old.len()]);
        let entries = move || {
            (start..count)
                .chain(0..start)
                .map(bucket)
                .flat_map(Bucket::chain)
                .flat_map(|bucket| &bucket.entries)
                .flatten()
                .take(many)
        };

        // All at once, as they do not need each other.
        for entry in entries() {
            prefetch(entry.address());
        }

        entries().map(|entry| (entry.name(), entry.value()))
    }

    /// Every entry exactly once.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.tables().flatten().flat_map(Bucket::iter)
    }

    /// Every entry exactly once, as it is kept.
    pub fn entries(&self) -> impl Iterator<Item = &Entry<V>> {
        self.tables().flatten().flat_map(Bucket::entries)
    }

    /// The entry whose name hashes to `wanted`, if there is one.
    pub fn entry_of(&self, wanted: u64) -> Option<(&[u8], &V)> {
        self.tables()
            .flat_map(|table| table[index(wanted, table.len())].chain())
            .flat_map(|bucket| bucket.tags.iter().zip(&bucket.entries))
            .filter(|(t, _)| **t == tag(wanted))
            .filter_map(|(_, entry)| entry.as_ref())
            .find(|entry| hash(entry.name()) == wanted)
            .map(|entry| (entry.name(), entry.value()))
    }

    /// Starts loading the buckets that a key with this hash may be in.
    pub fn prefetch_buckets(&self, hash: u64) {
        for table in self.tables() {
            prefetch(&raw const table[index(hash, table.len())]);
        }
    }

    /// Starts loading the entries whose tag fits, once their bucket is there.
    pub fn prefetch_entries(&self, hash: u64) {
        for table in self.tables() {
            let bucket = &table[index(hash, table.len())];
            let tagged = bucket.tags.iter().zip(&bucket.entries);

            for (_, entry) in tagged.filter(|(t, _)| **t == tag(hash)) {
                if let Some(entry) = entry {
                    prefetch(entry.address());
                }
            }
        }
    }

    fn find(&self, key: &[u8]) -> Option<&Entry<V>> {
        let hash = hash(key);
        self.tables()
            .find_map(|table| table[index(hash, table.len())].find(tag(hash), key))
    }

    fn find_mut(&mut self, hash: u64, key: &[u8]) -> Option<&mut Entry<V>> {
        let new = self.moving.as_deref_mut().map(|moving| &mut *moving.to);
        iter::once(&mut *self.table)
            .chain(new)
            .filter(|table| !table.is_empty())
            .find_map(|table| table[index(hash, table.len())].find_mut(tag(hash), key))
    }

    /// The value of `key`, advancing a rehash.
    pub fn get(&mut self, key: &[u8]) -> Option<&V> {
        self.rehash_step(1);
        self.find(key).map(Entry::value)
    }

    /// The value of `key`, to change it.
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.rehash_step(1);
        self.find_mut(hash(key), key).map(Entry::value_mut)
    }

    /// Like `get`, without advancing a rehash.
    pub fn peek(&self, key: &[u8]) -> Option<&V> {
        self.find(key).map(Entry::value)
    }

    /// The entry of `key`. It keeps its place in memory until it is removed.
    pub fn entry(&self, key: &[u8]) -> Option<&Entry<V>> {
        self.find(key)
    }

    /// Returns the previous value of `key`.
    pub fn insert(&mut self, key: &[u8], value: V) -> Option<V> {
        self.insert_over(key, value, |_, _| ())
    }

    /// Like `insert`, where `keep` first moves what is to be kept of the old
    /// value, which it is given last, to the new one.
    pub fn insert_over(
        &mut self,
        key: &[u8],
        mut value: V,
        keep: impl FnOnce(&mut V, &V),
    ) -> Option<V> {
        self.rehash_step(1);
        let hash = hash(key);

        if let Some(entry) = self.find_mut(hash, key) {
            let old = entry.value_mut();
            keep(&mut value, old);
            return Some(std::mem::replace(old, value));
        }

        self.add(hash, Entry::new(key, value));
        None
    }

    /// Adds an entry whose name, which hashes to `hash`, is not there.
    fn add(&mut self, hash: u64, entry: Entry<V>) {
        if !self.is_rehashing() && self.used >= limit(self.table.len()) {
            self.resize();
        }

        // New keys go to the new table only, so the old one just drains.
        let (table, used) = match &mut self.moving {
            Some(moving) => (&mut moving.to, &mut moving.used),
            None => (&mut self.table, &mut self.used),
        };
        table[index(hash, table.len())].push(tag(hash), entry);
        *used += 1;
    }

    /// Removes `key`, returning its value.
    pub fn remove(&mut self, key: &[u8]) -> Option<V> {
        self.rehash_step(1);
        let hash = hash(key);
        let new = self.moving.as_deref_mut();
        let new = new.map(|moving| (&mut moving.to, &mut moving.used));
        let entry = iter::once((&mut self.table, &mut self.used))
            .chain(new)
            .filter(|(table, _)| !table.is_empty())
            .find_map(|(table, used)| {
                let entry = table[index(hash, table.len())].take(tag(hash), key)?;
                *used -= 1;
                Some(entry)
            })?;
        self.shrink_if_sparse();
        Some(entry.into_value())
    }

    fn shrink_if_sparse(&mut self) {
        let size = self.table.len();

        if !self.is_rehashing() && size > 1 && self.used * MIN_FILL <= size * FILL {
            self.resize();
        }
    }

    /// Begins to move to a table that suits one entry more than there are.
    fn resize(&mut self) {
        let to = buckets(((self.used + 1) / FILL + 1).next_power_of_two());
        self.moving = Some(Box::new(Moving {
            to,
            used: 0,
            next: 0,
        }));
        // All there is to do where the old table had one bucket, or none.
        self.rehash_step(1);
    }

    /// Moves up to `n` buckets to the new table.
    pub fn rehash_step(&mut self, mut n: usize) {
        let Some(moving) = self.moving.as_deref_mut() else {
            return;
        };

        let mut empty_visits = n.saturating_mul(EMPTY_VISITS);

        while n > 0 && self.used > 0 {
            while self.table[moving.next].is_empty() {
                moving.next += 1;
                empty_visits -= 1;

                if empty_visits == 0 {
                    return;
                }
            }

            let mut chain = Some(std::mem::take(&mut self.table[moving.next]));

            while let Some(mut bucket) = chain {
                for entry in bucket.entries.iter_mut().filter_map(Option::take) {
                    let hash = hash(entry.name());
                    let b = index(hash, moving.to.len());
                    moving.to[b].push(tag(hash), entry);
                    self.used -= 1;
                    moving.used += 1;
                }

                chain = bucket.next.take().map(|next| *next);
            }

            moving.next += 1;
            n -= 1;
        }

        if self.used == 0
            && let Some(moving) = self.moving.take()
        {
            self.table = moving.to;
            self.used = moving.used;
            // Removals during the rehash may call for another. What was added
            // is seen to at the next insert.
            self.shrink_if_sparse();
        }
    }

    /// Rehashes for about `budget`, for use while idle.
    pub fn rehash_for(&mut self, budget: Duration) {
        let start = Instant::now();

        while self.is_rehashing() && start.elapsed() < budget {
            self.rehash_step(100);
        }
    }

    /// Visits one bucket group and returns the next cursor; 0 starts and ends a scan.
    ///
    /// Every key present for the whole scan is visited at least once, even across
    /// resizes. Keys may be visited twice.
    pub fn scan(&self, cursor: u64, mut visit: impl FnMut(&[u8], &V)) -> u64 {
        self.scan_entries(cursor, |entry| visit(entry.name(), entry.value()))
    }

    /// Like `scan`, for the entries.
    pub fn scan_entries(&self, cursor: u64, mut visit: impl FnMut(&Entry<V>)) -> u64 {
        let mut v = cursor;
        let mask_of = |t: &[Bucket<V>]| t.len() as u64 - 1;

        if self.is_empty() {
            return 0;
        }

        let Some(moving) = &self.moving else {
            let mask = mask_of(&self.table);

            for entry in self.table[(v & mask) as usize].entries() {
                visit(entry);
            }

            return next_cursor(v, mask);
        };

        let (mut small, mut large) = (&self.table, &moving.to);

        if small.len() > large.len() {
            std::mem::swap(&mut small, &mut large);
        }

        let (m0, m1) = (mask_of(small), mask_of(large));

        for entry in small[(v & m0) as usize].entries() {
            visit(entry);
        }

        // Then every bucket of the larger table that expands the small one.
        loop {
            for entry in large[(v & m1) as usize].entries() {
                visit(entry);
            }

            v = next_cursor(v, m1);

            if v & (m0 ^ m1) == 0 {
                return v;
            }
        }
    }
}

impl Dict<Trailing> {
    /// Stores `value` for `key`; true if the key is new.
    pub fn set_bytes(&mut self, key: &[u8], value: &[u8]) -> bool {
        self.rehash_step(1);
        let hash = hash(key);

        if let Some(entry) = self.find_mut(hash, key) {
            entry.set_bytes(value);
            return false;
        }

        self.add(hash, Entry::pair(key, value));
        true
    }
}

/// Increments the masked bits of `v` from the high end. Buckets that split or
/// merge on resize stay adjacent in this order.
fn next_cursor(v: u64, mask: u64) -> u64 {
    (v | !mask).reverse_bits().wrapping_add(1).reverse_bits()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pairs_hold_through_changes_of_length_and_moves() {
        let mut dict = Dict::<Trailing>::new();
        let mut model = std::collections::HashMap::new();
        let mut random = 1u64;

        let (steps, every) = if cfg!(miri) { (200, 40) } else { (30_000, 500) };

        for step in 0..steps {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let key = format!("field{}", random % 700).into_bytes();

            if random.is_multiple_of(5) {
                assert_eq!(dict.remove(&key).is_some(), model.remove(&key).is_some());
            } else {
                let value = vec![b'a' + (step % 26) as u8; (random >> 8) as usize % 90];
                let new = model.insert(key.clone(), value.clone()).is_none();
                assert_eq!(dict.set_bytes(&key, &value), new);
            }

            if step % every == 0 {
                let copy = dict.clone();
                let mut old = Leftovers::default();
                dict.repack(|_| None, &mut old);
                drop(old);

                for table in [&dict, &copy] {
                    let held = table
                        .entries()
                        .map(|e| (e.name().to_vec(), e.bytes().to_vec()));
                    assert_eq!(held.collect::<std::collections::HashMap<_, _>>(), model);
                }
            }
        }
    }
}
