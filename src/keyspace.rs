//! One table per hash slot, so that a slot's keys can be listed and moved.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use crate::dict::Dict;
use crate::prefetch::prefetch;
use crate::slot::{SLOT_BITS, SLOTS, key_slot};

/// Keys and values, grouped by hash slot.
pub struct Keyspace<V> {
    /// Allocated only while the slot holds keys.
    slots: Vec<Option<Box<Dict<V>>>>,
    used: BTreeSet<u16>,
    rehashing: BTreeSet<u16>,
    len: usize,
}

impl<V> Default for Keyspace<V> {
    fn default() -> Self {
        Self {
            slots: std::iter::repeat_with(|| None).take(SLOTS).collect(),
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
    pub fn slot_len(&self, slot: u16) -> usize {
        self.slots
            .get(usize::from(slot))
            .and_then(Option::as_ref)
            .map_or(0, |d| d.len())
    }

    /// Some key, picked by `random`. Slots after a gap are favored.
    pub fn random(&self, random: u64) -> Option<&[u8]> {
        let from = (random % SLOTS as u64) as u16;
        let slot = self.used.range(from..).next().or(self.used.first())?;
        self.slots[usize::from(*slot)]
            .as_ref()?
            .random(random >> SLOT_BITS)
    }

    /// Every entry, slot by slot.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.used
            .iter()
            .filter_map(|&slot| self.slots[usize::from(slot)].as_ref())
            .flat_map(|dict| dict.iter())
    }

    /// The first slot from `slot` on that holds keys.
    pub fn next_used(&self, slot: u16) -> Option<u16> {
        self.used.range(slot..).next().copied()
    }

    /// The entries of one slot.
    pub fn slot(&self, slot: u16) -> impl Iterator<Item = (&[u8], &V)> {
        let dict = self.slots[usize::from(slot)].as_ref();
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
            .map(|key| &self.slots[usize::from(key_slot(key))])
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
        // Skips hashing; the expiry table is often empty.
        if self.is_empty() {
            return None;
        }

        self.slots[usize::from(key_slot(key))].as_ref()?.peek(key)
    }

    /// The value of `key`, to change it.
    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        if self.is_empty() {
            return None;
        }

        let slot = key_slot(key);
        self.slots[usize::from(slot)].as_mut()?.get_mut(key)
    }

    /// Stores a value, returning the previous one.
    pub fn insert(&mut self, key: &[u8], value: V) -> Option<V> {
        let slot = key_slot(key);
        let dict = self.slots[usize::from(slot)].get_or_insert_default();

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

        let slot = key_slot(key);
        let dict = self.slots[usize::from(slot)].as_mut()?;
        let value = dict.remove(key)?;
        self.len -= 1;

        if dict.is_empty() {
            self.slots[usize::from(slot)] = None;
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
        let wanted = (cursor % SLOTS as u64) as u16;

        let Some(&slot) = self.used.range(wanted..).next() else {
            return 0;
        };

        let inner = if slot == wanted {
            cursor >> SLOT_BITS
        } else {
            0
        };

        let Some(dict) = &self.slots[usize::from(slot)] else {
            return 0;
        };

        match dict.scan(inner, visit) {
            0 => self
                .used
                .range(slot + 1..)
                .next()
                .map_or(0, |&next| u64::from(next)),
            inner => inner << SLOT_BITS | u64::from(slot),
        }
    }

    /// Spends up to `budget` on unfinished rehashes.
    pub fn rehash_for(&mut self, budget: Duration) {
        let start = Instant::now();

        while let Some(&slot) = self.rehashing.first() {
            let Some(left) = budget.checked_sub(start.elapsed()) else {
                return;
            };

            if let Some(dict) = &mut self.slots[usize::from(slot)] {
                dict.rehash_for(left);

                if dict.is_rehashing() {
                    return;
                }
            }

            self.rehashing.remove(&slot);
        }
    }
}
