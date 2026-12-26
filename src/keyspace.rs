//! One table per hash slot, so that a slot's keys can be listed and moved.

use std::collections::BTreeSet;
use std::hash::RandomState;
use std::time::{Duration, Instant};

use crate::dict::{self, Dict};
use crate::expiry::Place;
use crate::prefetch::prefetch;
use crate::slot::{SLOT_BITS, SLOTS, Slot};

/// Keys and values, grouped by hash slot.
pub struct Keyspace<V> {
    /// Allocated only while the slot holds keys.
    slots: Vec<Option<Box<Dict<V>>>>,
    used: BTreeSet<Slot>,
    rehashing: BTreeSet<Slot>,
    len: usize,
    /// One for all slots, so that a name hashes the same whether or not its slot
    /// has a table.
    hasher: RandomState,
}

impl<V> Default for Keyspace<V> {
    fn default() -> Self {
        Self {
            // Made at the first insert: an empty database takes next to nothing.
            slots: Vec::new(),
            used: BTreeSet::new(),
            rehashing: BTreeSet::new(),
            len: 0,
            hasher: RandomState::new(),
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
        self.slots
            .get(slot.index())
            .and_then(Option::as_ref)
            .map_or(0, |d| d.len())
    }

    /// Some key, picked by `random`. Slots after a gap are favored.
    pub fn random(&self, random: u64) -> Option<&[u8]> {
        let from = Slot::wrapping(random);
        let slot = self.used.range(from..).next().or(self.used.first())?;
        self.slots[slot.index()]
            .as_ref()?
            .random(random >> SLOT_BITS)
    }

    /// What stands for `key` where its name is not kept.
    pub fn place(&self, key: &[u8]) -> Place {
        Place::new(Slot::of(key), dict::hash(&self.hasher, key))
    }

    /// The key that `place` stands for, if it is there.
    pub fn name_of(&self, place: Place) -> Option<&[u8]> {
        let dict = self.slots.get(place.slot().index())?.as_ref()?;
        dict.name_of(place.hash())
    }

    /// Every entry, slot by slot.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.used
            .iter()
            .filter_map(|&slot| self.slots[slot.index()].as_ref())
            .flat_map(|dict| dict.iter())
    }

    /// The first slot from `slot` on that holds keys.
    pub fn next_used(&self, slot: Slot) -> Option<Slot> {
        self.used.range(slot..).next().copied()
    }

    /// The entries of one slot.
    pub fn slot(&self, slot: Slot) -> impl Iterator<Item = (&[u8], &V)> {
        let dict = self.slots.get(slot.index()).and_then(Option::as_ref);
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

        for slot in &slots {
            prefetch(&raw const **slot);
        }

        for dict in slots.iter().filter_map(|slot| slot.as_deref()) {
            // It takes up more than one line.
            prefetch(&raw const *dict);
            prefetch(
                (&raw const *dict)
                    .cast::<u8>()
                    .wrapping_add(size_of::<Dict<V>>() - 1),
            );
        }

        let found: Vec<_> = slots
            .iter()
            .zip(keys)
            .filter_map(|(slot, key)| {
                let dict = slot.as_deref()?;
                Some((dict, dict.prefetch_buckets(key)))
            })
            .collect();

        for (dict, hash) in found {
            dict.prefetch_entries(hash);
        }
    }

    /// The value of `key`, without advancing a rehash.
    pub fn peek(&self, key: &[u8]) -> Option<&V> {
        // Skips hashing; the table of fields that expire is often empty.
        if self.is_empty() {
            return None;
        }

        self.slots.get(Slot::of(key).index())?.as_ref()?.peek(key)
    }

    /// The value of `key`, to change it.
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        if self.is_empty() {
            return None;
        }

        let slot = Slot::of(key);
        self.slots.get_mut(slot.index())?.as_mut()?.get_mut(key)
    }

    /// Stores a value, returning the previous one.
    pub fn insert(&mut self, key: &[u8], value: V) -> Option<V> {
        let slot = Slot::of(key);
        if self.slots.is_empty() {
            self.slots.resize_with(SLOTS, || None);
        }

        let hasher = &self.hasher;
        let dict = self.slots[slot.index()]
            .get_or_insert_with(|| Box::new(Dict::with_hasher(hasher.clone())));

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
        let dict = self.slots[slot.index()].as_mut()?;
        let value = dict.remove(key)?;
        self.len -= 1;

        if dict.is_empty() {
            self.slots[slot.index()] = None;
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

        let Some(dict) = &self.slots[slot.index()] else {
            return 0;
        };

        match dict.scan(inner, visit) {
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

            if let Some(dict) = &mut self.slots[slot.index()] {
                dict.rehash_for(left);

                if dict.is_rehashing() {
                    return;
                }
            }

            self.rehashing.remove(&slot);
        }
    }
}
