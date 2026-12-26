//! Hash table with incremental rehashing, in buckets of one cache line, after
//! Valkey's `hashtable`.

use crate::footprint::Samples;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::iter;
use std::time::{Duration, Instant};

use crate::entry::Entry;
use crate::prefetch::prefetch;

/// Buckets of an empty table.
const INITIAL_SIZE: usize = 1;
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

/// Unlike `hash_one`, leaves out the length, which only matters between the parts
/// of a longer key.
pub fn hash(hasher: &RandomState, key: &[u8]) -> u64 {
    let mut hasher = hasher.build_hasher();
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

impl<V> Bucket<V> {
    fn chain(&self) -> impl Iterator<Item = &Self> {
        iter::successors(Some(self), |bucket| bucket.next.as_deref())
    }

    fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.chain()
            .flat_map(|bucket| bucket.entries.iter().flatten())
            .map(|entry| (entry.name(), entry.value()))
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

/// A hash table that resizes a few buckets at a time.
#[derive(Clone)]
pub struct Dict<V> {
    /// `[1]` is non-empty only while rehashing.
    tables: [Vec<Bucket<V>>; 2],
    used: [usize; 2],
    /// Next bucket of `tables[0]` to move.
    rehash_idx: Option<usize>,
    hasher: RandomState,
}

fn buckets<V>(size: usize) -> Vec<Bucket<V>> {
    iter::repeat_with(Bucket::default).take(size).collect()
}

impl<V> Default for Dict<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V> Dict<V> {
    /// Bytes it holds on the heap, with what `held` says each value holds.
    pub fn heap_size(&self, samples: Samples, held: impl Fn(&V) -> usize) -> usize {
        let buckets: usize = self
            .tables
            .iter()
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
                (table.capacity() + overflow) * size_of::<Bucket<V>>()
            })
            .sum();
        let entries = self
            .iter()
            .map(|(name, value)| Entry::<V>::size_for(name.len()) + held(value));
        buckets + samples.total(self.len(), entries)
    }

    /// An empty table.
    pub fn new() -> Self {
        Self::with_hasher(RandomState::new())
    }

    /// An empty table that hashes names with `hasher`.
    pub fn with_hasher(hasher: RandomState) -> Self {
        Self {
            tables: [buckets(INITIAL_SIZE), Vec::new()],
            used: [0, 0],
            rehash_idx: None,
            hasher,
        }
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.used[0] + self.used[1]
    }

    /// Whether there are no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether entries are still being moved to a new table.
    pub fn is_rehashing(&self) -> bool {
        self.rehash_idx.is_some()
    }

    /// Bucket count of the table being filled.
    pub fn capacity(&self) -> usize {
        self.tables[usize::from(self.is_rehashing())].len()
    }

    /// Some key, picked by `random`. Not uniform across buckets.
    pub fn random(&self, mut random: u64) -> Option<&[u8]> {
        if self.is_empty() {
            return None;
        }

        let (old, new) = (self.tables[0].len(), self.tables[1].len());
        // Buckets already moved are empty.
        let skip = self.rehash_idx.unwrap_or(0);

        loop {
            let i = skip + (random % (old - skip + new) as u64) as usize;

            let bucket = if i < old {
                &self.tables[0][i]
            } else {
                &self.tables[1][i - old]
            };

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
    pub fn fair_random(&self, mut random: u64) -> Option<&[u8]> {
        // Places tried in a bucket, more than most hold.
        const PLACES: usize = 2 * WAYS;

        if self.is_empty() {
            return None;
        }

        let (old, new) = (self.tables[0].len(), self.tables[1].len());
        // Buckets already moved are empty.
        let skip = self.rehash_idx.unwrap_or(0);
        let mut draw = move || {
            random = random.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29) ^ 1;
            random
        };

        loop {
            let i = skip + (draw() % (old - skip + new) as u64) as usize;

            let bucket = if i < old {
                &self.tables[0][i]
            } else {
                &self.tables[1][i - old]
            };

            // A place that holds nothing starts over: taking any entry of the
            // bucket would favor those in buckets that hold few.
            let places = bucket.iter().count().max(PLACES) as u64;

            if let Some((key, _)) = bucket.iter().nth((draw() % places) as usize) {
                return Some(key);
            }
        }
    }

    /// Every entry exactly once.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.tables.iter().flatten().flat_map(Bucket::iter)
    }

    fn hash(&self, key: &[u8]) -> u64 {
        hash(&self.hasher, key)
    }

    /// The name that hashes to `hash`, if there is one.
    pub fn name_of(&self, hash: u64) -> Option<&[u8]> {
        let tables = self.tables.iter().filter(|table| !table.is_empty());

        tables
            .flat_map(|table| table[hash as usize & (table.len() - 1)].chain())
            .flat_map(|bucket| bucket.tags.iter().zip(&bucket.entries))
            .filter(|(t, _)| **t == tag(hash))
            .filter_map(|(_, entry)| entry.as_ref().map(Entry::name))
            .find(|name| self.hash(name) == hash)
    }

    /// Starts loading the buckets that may hold `key`, and returns its hash.
    pub fn prefetch_buckets(&self, key: &[u8]) -> u64 {
        let hash = self.hash(key);

        for table in self.tables.iter().filter(|table| !table.is_empty()) {
            prefetch(&raw const table[hash as usize & (table.len() - 1)]);
        }

        hash
    }

    /// Starts loading the entries whose tag fits, once their bucket is there.
    pub fn prefetch_entries(&self, hash: u64) {
        for table in self.tables.iter().filter(|table| !table.is_empty()) {
            let bucket = &table[hash as usize & (table.len() - 1)];
            let tagged = bucket.tags.iter().zip(&bucket.entries);

            for (_, entry) in tagged.filter(|(t, _)| **t == tag(hash)) {
                if let Some(entry) = entry {
                    prefetch(entry.address());
                }
            }
        }
    }

    fn find(&self, key: &[u8]) -> Option<&Entry<V>> {
        let hash = self.hash(key);
        self.tables
            .iter()
            .filter(|table| !table.is_empty())
            .find_map(|table| table[hash as usize & (table.len() - 1)].find(tag(hash), key))
    }

    fn find_mut(&mut self, hash: u64, key: &[u8]) -> Option<&mut Entry<V>> {
        self.tables
            .iter_mut()
            .filter(|table| !table.is_empty())
            .find_map(|table| {
                let b = hash as usize & (table.len() - 1);
                table[b].find_mut(tag(hash), key)
            })
    }

    /// The value of `key`, advancing a rehash.
    pub fn get(&mut self, key: &[u8]) -> Option<&V> {
        self.rehash_step(1);
        self.find(key).map(Entry::value)
    }

    /// The value of `key`, to change it.
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.rehash_step(1);
        let hash = self.hash(key);
        self.find_mut(hash, key).map(Entry::value_mut)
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
        self.rehash_step(1);
        let hash = self.hash(key);

        if let Some(entry) = self.find_mut(hash, key) {
            return Some(std::mem::replace(entry.value_mut(), value));
        }

        // New keys go to the new table only, so the old one just drains.
        let t = usize::from(self.is_rehashing());
        let b = hash as usize & (self.tables[t].len() - 1);
        self.tables[t][b].push(tag(hash), Entry::new(key, value));
        self.used[t] += 1;
        self.resize_if_needed();
        None
    }

    /// Removes `key`, returning its value.
    pub fn remove(&mut self, key: &[u8]) -> Option<V> {
        self.rehash_step(1);
        let hash = self.hash(key);
        let (t, entry) = self.tables.iter_mut().enumerate().find_map(|(t, table)| {
            let b = (hash as usize) & table.len().checked_sub(1)?;
            Some((t, table[b].take(tag(hash), key)?))
        })?;
        self.used[t] -= 1;
        self.resize_if_needed();
        Some(entry.into_value())
    }

    fn resize_if_needed(&mut self) {
        if self.is_rehashing() {
            return;
        }

        let (len, size) = (self.used[0], self.tables[0].len());

        let fits = |len: usize| (len / FILL + 1).next_power_of_two().max(INITIAL_SIZE);
        let target = if len >= size * FILL || (size > INITIAL_SIZE && len * MIN_FILL <= size * FILL)
        {
            fits(len)
        } else {
            return;
        };

        self.tables[1] = buckets(target);
        self.rehash_idx = Some(0);
    }

    /// Moves up to `n` buckets to the new table.
    pub fn rehash_step(&mut self, mut n: usize) {
        let Some(mut idx) = self.rehash_idx else {
            return;
        };

        let mut empty_visits = n.saturating_mul(EMPTY_VISITS);

        while n > 0 && self.used[0] > 0 {
            while self.tables[0][idx].is_empty() {
                idx += 1;
                empty_visits -= 1;

                if empty_visits == 0 {
                    self.rehash_idx = Some(idx);
                    return;
                }
            }

            let mut chain = Some(std::mem::take(&mut self.tables[0][idx]));

            while let Some(mut bucket) = chain {
                for entry in bucket.entries.iter_mut().filter_map(Option::take) {
                    let hash = self.hash(entry.name());
                    let b = hash as usize & (self.tables[1].len() - 1);
                    self.tables[1][b].push(tag(hash), entry);
                    self.used[0] -= 1;
                    self.used[1] += 1;
                }

                chain = bucket.next.take().map(|next| *next);
            }

            idx += 1;
            n -= 1;
        }

        if self.used[0] == 0 {
            self.tables[0] = std::mem::take(&mut self.tables[1]);
            self.used = [self.used[1], 0];
            self.rehash_idx = None;
            // Removals during the rehash may call for another.
            self.resize_if_needed();
        } else {
            self.rehash_idx = Some(idx);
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
        let mut v = cursor;
        let mask_of = |t: &[Bucket<V>]| t.len() as u64 - 1;

        if !self.is_rehashing() {
            let mask = mask_of(&self.tables[0]);

            for (k, val) in self.tables[0][(v & mask) as usize].iter() {
                visit(k, val);
            }

            return next_cursor(v, mask);
        }

        let (mut small, mut large) = (&self.tables[0], &self.tables[1]);

        if small.len() > large.len() {
            std::mem::swap(&mut small, &mut large);
        }

        let (m0, m1) = (mask_of(small), mask_of(large));

        for (k, val) in small[(v & m0) as usize].iter() {
            visit(k, val);
        }

        // Then every bucket of the larger table that expands the small one.
        loop {
            for (k, val) in large[(v & m1) as usize].iter() {
                visit(k, val);
            }

            v = next_cursor(v, m1);

            if v & (m0 ^ m1) == 0 {
                return v;
            }
        }
    }
}

/// Increments the masked bits of `v` from the high end. Buckets that split or
/// merge on resize stay adjacent in this order.
fn next_cursor(v: u64, mask: u64) -> u64 {
    (v | !mask).reverse_bits().wrapping_add(1).reverse_bits()
}
