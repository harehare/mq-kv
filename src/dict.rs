//! Hash table with incremental rehashing, in buckets of one cache line, after
//! Valkey's `hashtable`.

use std::borrow::Borrow;
use std::hash::{BuildHasher, Hash, RandomState};
use std::iter;
use std::time::{Duration, Instant};

/// Buckets of an empty table.
const INITIAL_SIZE: usize = 1;
/// Entries that fit a bucket itself.
const WAYS: usize = 6;
/// Grow when buckets hold this many entries on average.
const FILL: usize = 5;
/// Shrink when fewer than 1 in `MIN_FILL` of that would be held.
const MIN_FILL: usize = 8;
/// Empty buckets one rehash step may skip, per bucket it moves.
const EMPTY_VISITS: usize = 10;

/// Part of a hash, kept beside each entry so that most other keys are passed
/// over without reading them. Taken from the end the bucket index does not use.
fn tag(hash: u64) -> u8 {
    (hash >> 56) as u8
}

/// One cache line: the tags, the entries and a bucket for what did not fit.
#[derive(Clone)]
#[repr(align(64))]
struct Bucket<K, V> {
    tags: [u8; WAYS],
    entries: [Option<Box<(K, V)>>; WAYS],
    next: Option<Box<Bucket<K, V>>>,
}

impl<K, V> Default for Bucket<K, V> {
    fn default() -> Self {
        Self {
            tags: [0; WAYS],
            entries: [const { None }; WAYS],
            next: None,
        }
    }
}

impl<K: Eq, V> Bucket<K, V> {
    fn chain(&self) -> impl Iterator<Item = &Self> {
        iter::successors(Some(self), |bucket| bucket.next.as_deref())
    }

    fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.chain()
            .flat_map(|bucket| bucket.entries.iter().flatten())
            .map(|entry| (&entry.0, &entry.1))
    }

    fn is_empty(&self) -> bool {
        self.next.is_none() && self.entries.iter().all(Option::is_none)
    }

    /// Where `key` is in this bucket, not looking further.
    fn position<Q>(&self, tag: u8, key: &Q) -> Option<usize>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        (0..WAYS).find(|&i| {
            self.tags[i] == tag
                && self.entries[i]
                    .as_ref()
                    .is_some_and(|entry| entry.0.borrow() == key)
        })
    }

    fn find<Q>(&self, tag: u8, key: &Q) -> Option<&(K, V)>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.chain()
            .find_map(|bucket| bucket.entries[bucket.position(tag, key)?].as_deref())
    }

    fn find_mut<Q>(&mut self, tag: u8, key: &Q) -> Option<&mut (K, V)>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        match self.position(tag, key) {
            Some(i) => self.entries[i].as_deref_mut(),
            None => self.next.as_mut()?.find_mut(tag, key),
        }
    }

    /// Adds an entry whose key is not there.
    fn push(&mut self, tag: u8, entry: Box<(K, V)>) {
        match self.entries.iter().position(Option::is_none) {
            Some(i) => {
                self.tags[i] = tag;
                self.entries[i] = Some(entry);
            }
            None => self.next.get_or_insert_default().push(tag, entry),
        }
    }

    fn take<Q>(&mut self, tag: u8, key: &Q) -> Option<Box<(K, V)>>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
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
pub struct Dict<K, V> {
    /// `[1]` is non-empty only while rehashing.
    tables: [Vec<Bucket<K, V>>; 2],
    used: [usize; 2],
    /// Next bucket of `tables[0]` to move.
    rehash_idx: Option<usize>,
    hasher: RandomState,
}

fn buckets<K, V>(size: usize) -> Vec<Bucket<K, V>> {
    iter::repeat_with(Bucket::default).take(size).collect()
}

impl<K: Hash + Eq, V> Default for Dict<K, V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Hash + Eq, V> Dict<K, V> {
    /// An empty table.
    pub fn new() -> Self {
        Self {
            tables: [buckets(INITIAL_SIZE), Vec::new()],
            used: [0, 0],
            rehash_idx: None,
            hasher: RandomState::new(),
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
    pub fn random(&self, mut random: u64) -> Option<&K> {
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

    /// Every entry exactly once.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.tables.iter().flatten().flat_map(Bucket::iter)
    }

    fn find<Q>(&self, key: &Q) -> Option<&(K, V)>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hasher.hash_one(key);
        self.tables
            .iter()
            .filter(|table| !table.is_empty())
            .find_map(|table| table[hash as usize & (table.len() - 1)].find(tag(hash), key))
    }

    fn find_mut<Q>(&mut self, hash: u64, key: &Q) -> Option<&mut (K, V)>
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.tables
            .iter_mut()
            .filter(|table| !table.is_empty())
            .find_map(|table| {
                let b = hash as usize & (table.len() - 1);
                table[b].find_mut(tag(hash), key)
            })
    }

    /// The value of `key`, advancing a rehash.
    pub fn get<Q>(&mut self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.rehash_step(1);
        self.find(key).map(|(_, value)| value)
    }

    /// The value of `key`, to change it.
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.rehash_step(1);
        let hash = self.hasher.hash_one(key);
        self.find_mut(hash, key).map(|(_, value)| value)
    }

    /// Like `get`, without advancing a rehash.
    pub fn peek<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.find(key).map(|(_, value)| value)
    }

    /// Returns the previous value of `key`.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.rehash_step(1);
        let hash = self.hasher.hash_one(&key);

        if let Some(entry) = self.find_mut(hash, &key) {
            return Some(std::mem::replace(&mut entry.1, value));
        }

        // New keys go to the new table only, so the old one just drains.
        let t = usize::from(self.is_rehashing());
        let b = hash as usize & (self.tables[t].len() - 1);
        self.tables[t][b].push(tag(hash), Box::new((key, value)));
        self.used[t] += 1;
        self.resize_if_needed();
        None
    }

    /// Removes `key`, returning its value.
    pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.rehash_step(1);
        let hash = self.hasher.hash_one(key);
        let (t, entry) = self.tables.iter_mut().enumerate().find_map(|(t, table)| {
            let b = (hash as usize) & table.len().checked_sub(1)?;
            Some((t, table[b].take(tag(hash), key)?))
        })?;
        self.used[t] -= 1;
        self.resize_if_needed();
        Some(entry.1)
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
                    let hash = self.hasher.hash_one(&entry.0);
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
    pub fn scan(&self, cursor: u64, mut visit: impl FnMut(&K, &V)) -> u64 {
        let mut v = cursor;
        let mask_of = |t: &[Bucket<K, V>]| t.len() as u64 - 1;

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
