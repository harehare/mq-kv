//! One table per hash slot, so that a slot's keys can be listed and moved.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use crate::dict::{self, Dict};
use crate::expiry::Place;
use crate::prefetch::prefetch;
use crate::slot::{SLOT_BITS, SLOTS, Slot};

/// Keys and values, grouped by hash slot.
pub struct Keyspace<V> {
    /// Made at the first insert: an empty database takes next to nothing.
    slots: Vec<Dict<V>>,
    used: BTreeSet<Slot>,
    rehashing: BTreeSet<Slot>,
    len: usize,
}

impl<V> Default for Keyspace<V> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            used: BTreeSet::new(),
            rehashing: BTreeSet::new(),
            len: 0,
        }
    }
}

impl<V> Keyspace<V> {
    /// Number of keys.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are no keys.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Number of keys in `slot`.
    pub fn slot_len(&self, slot: Slot) -> usize {
        self.slots.get(slot.index()).map_or(0, Dict::len)
    }

    /// Some key, picked by `random`. Slots after a gap are favored.
    pub fn random(&self, random: u64) -> Option<&[u8]> {
        let from = Slot::wrapping(random);
        let slot = self.used.range(from..).next().or(self.used.first())?;
        self.slots[slot.index()].random(random >> SLOT_BITS)
    }

    /// What stands for `key` where its name is not kept.
    pub fn place(&self, key: &[u8]) -> Place {
        Place::new(Slot::of(key), dict::hash(key))
    }

    /// The key that `place` stands for, if it is there.
    pub fn name_of(&self, place: Place) -> Option<&[u8]> {
        let dict = self.slots.get(place.slot().index())?;
        dict.name_of(place.hash())
    }

    /// Every entry, slot by slot.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.used
            .iter()
            .flat_map(|slot| self.slots[slot.index()].iter())
    }

    /// The first slot from `slot` on that holds keys.
    pub fn next_used(&self, slot: Slot) -> Option<Slot> {
        self.used.range(slot..).next().copied()
    }

    /// The entries of one slot.
    pub fn slot(&self, slot: Slot) -> impl Iterator<Item = (&[u8], &V)> {
        let dict = self.slots.get(slot.index());
        dict.into_iter().flat_map(|dict| dict.iter())
    }

    /// Loads what looking up each of `keys` will read, all at once: every step
    /// needs what the one before it loaded, but the keys do not need each other.
    pub fn prefetch(&self, keys: &[&[u8]]) {
        if self.is_empty() {
            return;
        }

        let slots: Vec<_> = keys
            .iter()
            .map(|key| &self.slots[Slot::of(key).index()])
            .collect();

        for &dict in &slots {
            // It can lie across two lines.
            let start = &raw const *dict;
            prefetch(start);
            prefetch(start.cast::<u8>().wrapping_add(size_of::<Dict<V>>() - 1));
        }

        let hashes: Vec<_> = keys.iter().map(|key| dict::hash(key)).collect();

        for (dict, &hash) in slots.iter().zip(&hashes) {
            dict.prefetch_buckets(hash);
        }

        for (dict, &hash) in slots.iter().zip(&hashes) {
            dict.prefetch_entries(hash);
        }
    }

    /// The value of `key`, without advancing a rehash.
    pub fn peek(&self, key: &[u8]) -> Option<&V> {
        // Skips hashing; the table of fields that expire is often empty.
        if self.is_empty() {
            return None;
        }

        self.slots.get(Slot::of(key).index())?.peek(key)
    }

    /// The value of `key`, to change it.
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        if self.is_empty() {
            return None;
        }

        let slot = Slot::of(key);
        self.slots.get_mut(slot.index())?.get_mut(key)
    }

    /// Stores a value, returning the previous one.
    pub fn insert(&mut self, key: &[u8], value: V) -> Option<V> {
        let slot = Slot::of(key);
        if self.slots.is_empty() {
            self.slots.resize_with(SLOTS, Dict::new);
        }

        let dict = &mut self.slots[slot.index()];

        if dict.is_empty() {
            self.used.insert(slot);
        }

        let old = dict.insert(key, value);

        if dict.is_rehashing() {
            self.rehashing.insert(slot);
        }

        self.len += usize::from(old.is_none());
        old
    }

    /// Removes `key`, returning its value.
    pub fn remove(&mut self, key: &[u8]) -> Option<V> {
        if self.is_empty() {
            return None;
        }

        let slot = Slot::of(key);
        let dict = self.slots.get_mut(slot.index())?;
        let value = dict.remove(key)?;
        self.len -= 1;

        if dict.is_empty() {
            *dict = Dict::new();
            self.used.remove(&slot);
            self.rehashing.remove(&slot);
        } else if dict.is_rehashing() {
            self.rehashing.insert(slot);
        }

        Some(value)
    }

    /// Like `Dict::scan`. The low bits of the cursor hold the slot, the rest
    /// that slot's cursor.
    pub fn scan(&self, cursor: u64, visit: impl FnMut(&[u8], &V)) -> u64 {
        let wanted = Slot::wrapping(cursor);

        let Some(&slot) = self.used.range(wanted..).next() else {
            return 0;
        };

        let inner = if slot == wanted {
            cursor >> SLOT_BITS
        } else {
            0
        };

        match self.slots[slot.index()].scan(inner, visit) {
            0 => slot
                .next()
                .and_then(|after| self.next_used(after))
                .map_or(0, |next| u64::from(next.get())),
            inner => inner << SLOT_BITS | u64::from(slot.get()),
        }
    }

    /// Spends up to `budget` on unfinished rehashes.
    pub fn rehash_for(&mut self, budget: Duration) {
        let start = Instant::now();

        while let Some(&slot) = self.rehashing.first() {
            let Some(left) = budget.checked_sub(start.elapsed()) else {
                return;
            };

            let dict = &mut self.slots[slot.index()];
            dict.rehash_for(left);

            if dict.is_rehashing() {
                return;
            }

            self.rehashing.remove(&slot);
        }
    }
}
