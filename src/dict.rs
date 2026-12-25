//! Chained hash table with incremental rehashing, after Valkey's classic `dict`.

use std::borrow::Borrow;
use std::hash::{BuildHasher, Hash, RandomState};
use std::time::{Duration, Instant};

const INITIAL_SIZE: usize = 4;
/// Shrink when fewer than 1 in `MIN_FILL` buckets would be used.
const MIN_FILL: usize = 8;
/// Empty buckets one rehash step may skip, per bucket it moves.
const EMPTY_VISITS: usize = 10;

type Bucket<K, V> = Vec<(K, V)>;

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

/// Grows a chain by exactly one, as most hold a single entry.
fn push<K, V>(bucket: &mut Bucket<K, V>, entry: (K, V)) {
    bucket.reserve_exact(1);
    bucket.push(entry);
}

fn buckets<K, V>(size: usize) -> Vec<Bucket<K, V>> {
    std::iter::repeat_with(Vec::new).take(size).collect()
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

    fn find<Q>(&self, key: &Q) -> Option<(usize, usize, usize)>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hasher.hash_one(key) as usize;

        for (t, table) in self.tables.iter().enumerate() {
            if table.is_empty() {
                continue;
            }

            let b = hash & (table.len() - 1);

            if let Some(i) = table[b].iter().position(|(k, _)| k.borrow() == key) {
                return Some((t, b, i));
            }
        }

        None
    }

    /// Some key, picked by `random`. Not uniform across chains.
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

            if !bucket.is_empty() {
                return Some(&bucket[(random % bucket.len() as u64) as usize].0);
            }
        }
    }

    /// Every entry exactly once.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.tables.iter().flatten().flatten().map(|(k, v)| (k, v))
    }

    /// The value of `key`, advancing a rehash.
    pub fn get<Q>(&mut self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.rehash_step(1);
        let (t, b, i) = self.find(key)?;
        Some(&self.tables[t][b][i].1)
    }

    /// The value of `key`, to change it.
    pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.rehash_step(1);
        let (t, b, i) = self.find(key)?;
        Some(&mut self.tables[t][b][i].1)
    }

    /// Like `get`, without advancing a rehash.
    pub fn peek<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let (t, b, i) = self.find(key)?;
        Some(&self.tables[t][b][i].1)
    }

    /// Returns the previous value of `key`.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.rehash_step(1);

        if let Some((t, b, i)) = self.find(&key) {
            return Some(std::mem::replace(&mut self.tables[t][b][i].1, value));
        }

        // New keys go to the new table only, so the old one just drains.
        let t = usize::from(self.is_rehashing());
        let b = self.hasher.hash_one(&key) as usize & (self.tables[t].len() - 1);
        push(&mut self.tables[t][b], (key, value));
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
        let (t, b, i) = self.find(key)?;
        let (_, value) = self.tables[t][b].swap_remove(i);
        self.used[t] -= 1;
        self.resize_if_needed();
        Some(value)
    }

    fn resize_if_needed(&mut self) {
        if self.is_rehashing() {
            return;
        }

        let (len, size) = (self.used[0], self.tables[0].len());

        let target = if len >= size {
            (len + 1).next_power_of_two()
        } else if size > INITIAL_SIZE && len * MIN_FILL <= size {
            len.next_power_of_two().max(INITIAL_SIZE)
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

            for (key, value) in std::mem::take(&mut self.tables[0][idx]) {
                let b = self.hasher.hash_one(&key) as usize & (self.tables[1].len() - 1);
                push(&mut self.tables[1][b], (key, value));
                self.used[0] -= 1;
                self.used[1] += 1;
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

            for (k, val) in &self.tables[0][(v & mask) as usize] {
                visit(k, val);
            }

            return next_cursor(v, mask);
        }

        let (mut small, mut large) = (&self.tables[0], &self.tables[1]);

        if small.len() > large.len() {
            std::mem::swap(&mut small, &mut large);
        }

        let (m0, m1) = (mask_of(small), mask_of(large));

        for (k, val) in &small[(v & m0) as usize] {
            visit(k, val);
        }

        // Then every bucket of the larger table that expands the small one.
        loop {
            for (k, val) in &large[(v & m1) as usize] {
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
