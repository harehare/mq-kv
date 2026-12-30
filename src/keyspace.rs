//! One table per hash slot, so that a slot's keys can be listed and moved.

use std::collections::BTreeSet;
use std::time::Duration;

use crate::entry::Trail;
use crate::time::Instant;

use crate::dict::{self, Dict, Leftovers};
use crate::expiry::Place;
use crate::prefetch::prefetch;
use crate::slot::{SLOT_BITS, SLOTS, Slot, SlotCounts};

/// Up to how many keys of a slot are counted through to find one.
const FEW: usize = 32;

/// Keys and values, grouped by hash slot.
pub struct Keyspace<V> {
    /// Made at the first insert: an empty database takes next to nothing.
    slots: Vec<Dict<V>>,
    used: BTreeSet<Slot>,
    counts: SlotCounts,
    rehashing: BTreeSet<Slot>,
    len: usize,
}

impl<V: Trail> Default for Keyspace<V> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            used: BTreeSet::new(),
            counts: SlotCounts::default(),
            rehashing: BTreeSet::new(),
            len: 0,
        }
    }
}

impl<V: Trail> Keyspace<V> {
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

    /// Some key, picked by `random`, each as likely as any other.
    pub fn random(&self, random: u64) -> Option<&[u8]> {
        self.random_entry(random).map(|(key, _)| key)
    }

    /// Like `random`, with its value.
    pub fn random_entry(&self, random: u64) -> Option<(&[u8], &V)> {
        let nth = random.checked_rem(self.len as u64)?;
        let (slot, nth) = self.counts.find(nth as usize);
        let dict = &self.slots[slot.index()];

        // Most slots hold so few that going through them is quickest.
        if dict.len() <= FEW {
            return dict.iter().nth(nth);
        }

        // Not the same draw again, which already chose the slot.
        dict.fair_random(random.rotate_left(32))
    }

    /// Shows `visit` `many` keys, for choosing among them. They are taken from as
    /// few slots as hold that many: keys are spread over the slots by their
    /// hash, so those of one are as good a sample as any.
    pub fn sample(
        &self,
        many: usize,
        mut draw: impl FnMut() -> u64,
        mut visit: impl FnMut(&[u8], &V),
    ) {
        let mut left = many;

        // With fewer keys than that, some are shown again.
        while left > 0
            && let Some(nth) = draw().checked_rem(self.len as u64)
        {
            let (slot, _) = self.counts.find(nth as usize);

            for (key, value) in self.slots[slot.index()].neighbors(draw(), left) {
                visit(key, value);
                left -= 1;
            }
        }
    }

    /// What stands for `key` where its name is not kept.
    pub fn place(&self, key: &[u8]) -> Place {
        Place::new(Slot::of(key), dict::hash(key))
    }

    /// The key that `place` stands for, if it is there.
    pub fn name_of(&self, place: Place) -> Option<&[u8]> {
        self.entry_of(place).map(|(name, _)| name)
    }

    /// Like `name_of`, with its value.
    pub fn entry_of(&self, place: Place) -> Option<(&[u8], &V)> {
        let dict = self.slots.get(place.slot().index())?;
        dict.entry_of(place.hash())
    }

    /// Loads what `entry_of` will read for each of `places`, all at once.
    pub fn prefetch_places(&self, places: impl Iterator<Item = Place> + Clone) {
        if self.is_empty() {
            return;
        }

        let dict = |place: &Place| &self.slots[place.slot().index()];

        for place in places.clone() {
            prefetch(&raw const *dict(&place));
        }

        for place in places.clone() {
            dict(&place).prefetch_buckets(place.hash());
        }

        for place in places {
            dict(&place).prefetch_entries(place.hash());
        }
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
        self.insert_over(key, value, |_, _| ())
    }

    /// Like `Dict::insert_over`.
    pub fn insert_over(
        &mut self,
        key: &[u8],
        value: V,
        keep: impl FnOnce(&mut V, &V),
    ) -> Option<V> {
        let slot = Slot::of(key);
        if self.slots.is_empty() {
            self.slots.resize_with(SLOTS, Dict::new);
        }

        let dict = &mut self.slots[slot.index()];

        if dict.is_empty() {
            self.used.insert(slot);
        }

        let old = dict.insert_over(key, value, keep);

        if dict.is_rehashing() {
            self.rehashing.insert(slot);
        }

        if old.is_none() {
            self.len += 1;
            self.counts.add(slot);
        }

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
        self.counts.take(slot);

        if dict.is_empty() {
            *dict = Dict::new();
            self.used.remove(&slot);
            self.rehashing.remove(&slot);
        } else if dict.is_rehashing() {
            self.rehashing.insert(slot);
        }

        Some(value)
    }

    /// Goes on with `scan` until about `count` keys have been shown, or enough
    /// of a sparse table has been looked through, and returns the next cursor.
    ///
    /// The slots in use are gone through once, not looked up again for each.
    pub fn scan_about(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], &V)) -> u64 {
        let wanted = Slot::wrapping(cursor);
        let mut slots = self.used.range(wanted..).copied().peekable();
        let mut inner = if slots.peek() == Some(&wanted) {
            cursor >> SLOT_BITS
        } else {
            0
        };
        let mut seen = 0;
        // Bounds the work on a sparse table.
        let mut left = count.saturating_mul(10);

        while let Some(slot) = slots.next() {
            let dict = &self.slots[slot.index()];

            loop {
                inner = dict.scan(inner, |key, value| {
                    seen += 1;
                    visit(key, value);
                });
                left = left.saturating_sub(1);

                if inner == 0 {
                    break;
                }

                if seen >= count || left == 0 {
                    return inner << SLOT_BITS | u64::from(slot.get());
                }
            }

            if seen >= count || left == 0 {
                return slots.peek().map_or(0, |next| u64::from(next.get()));
            }
        }

        0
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

    /// Like `Dict::repack`, for one slot.
    pub fn repack(
        &mut self,
        slot: Slot,
        renew: impl FnMut(&V) -> Option<V>,
        old: &mut Leftovers<V>,
    ) {
        if let Some(dict) = self.slots.get_mut(slot.index()) {
            dict.repack(renew, old);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eviction::Rng;
    use crate::expiry::Expiries;
    use crate::time::UnixMillis;
    use std::collections::HashMap;

    #[test]
    fn going_on_from_each_cursor_shows_every_key() {
        // Slots with one key each, and two that hold many.
        for (alone, together) in [(0, 0), (1, 0), (300, 0), (50, 500), (0, 2000)] {
            let mut keys = Keyspace::default();

            for i in 0..alone + together {
                let tag = if i < alone { i } else { i % 2 };
                keys.insert(format!("{{{tag}}}{i}").as_bytes(), ());
            }

            for count in [1, 3, 100, usize::MAX] {
                let mut shown = std::collections::HashSet::new();
                let (mut cursor, mut calls) = (0, 0);

                loop {
                    cursor = keys.scan_about(cursor, count, |key, ()| {
                        shown.insert(key.to_vec());
                    });
                    calls += 1;
                    assert!(calls <= 100_000);

                    if cursor == 0 {
                        break;
                    }
                }

                assert_eq!(shown.len(), alone + together, "count {count}");
            }
        }
    }

    #[test]
    fn each_key_is_as_likely_as_any_other() {
        let mut rng = Rng::default();
        // Slots with one key, gaps before them, and slots that hold many.
        for (alone, together) in [(300, 0), (50, 150), (0, 200)] {
            let (mut keys, mut expiries) = (Keyspace::default(), Expiries::default());

            for i in 0..alone + together {
                let tag = if i < alone { i } else { i % 2 };
                let key = format!("{{{tag}}}{i}");
                keys.insert(key.as_bytes(), ());
                expiries.insert(keys.place(key.as_bytes()), UnixMillis::saturating(1));
            }

            let mut drawn: [HashMap<Vec<u8>, u32>; 2] = Default::default();
            let count = keys.len();

            for _ in 0..count * 200 {
                let key = keys.random(rng.draw()).unwrap();
                *drawn[0].entry(key.to_vec()).or_default() += 1;
                let place = expiries.random(rng.draw()).unwrap();
                let key = keys.name_of(place).unwrap();
                *drawn[1].entry(key.to_vec()).or_default() += 1;
            }

            // 200 each, give or take what chance makes likely. The times are
            // only about fair where a slot holds many.
            let fair = 120..280;
            let rough = if together > 0 { 40..500 } else { 120..280 };

            for (times, wanted) in drawn.iter().zip([fair, rough]) {
                assert_eq!(times.len(), count, "{alone} {together}");
                assert!(
                    times.values().all(|n| wanted.contains(n)),
                    "{alone} {together} {:?} {:?}",
                    times.values().min(),
                    times.values().max()
                );
            }
        }
    }
}
