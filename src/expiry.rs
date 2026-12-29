//! When keys expire. A key is known here by its slot and the hash of its name
//! alone: the name is in the keyspace already, and can be found there again by
//! the hash.
//!
//! Two keys of one slot with the same hash would share a time. The hash is 64
//! bits under a random key, so that does not happen by chance, nor can a client
//! bring it about.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use crate::prefetch::prefetch;
use crate::slot::{SLOTS, Slot, SlotCounts};
use crate::time::UnixMillis;

/// What stands for a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place {
    slot: Slot,
    hash: NonZeroU64,
}

impl Place {
    /// That of a name in `slot` which hashes to `hash`.
    pub fn new(slot: Slot, hash: u64) -> Self {
        let hash = NonZeroU64::new(hash).unwrap_or(NonZeroU64::MIN);
        Self { slot, hash }
    }

    /// The slot of the key.
    pub fn slot(self) -> Slot {
        self.slot
    }

    /// The hash of its name.
    pub fn hash(self) -> u64 {
        self.hash.get()
    }
}

/// The times of one slot, in the order of the hashes.
enum Times {
    /// A node of a tree has room for 11, much of it empty in most slots.
    Few(Vec<(NonZeroU64, UnixMillis)>),
    /// A tree grows by a node at a time: a long array would be copied whole, and
    /// what it leaves behind fits nothing else.
    #[expect(clippy::box_collection, reason = "keeps the other kind small")]
    Many(Box<BTreeMap<NonZeroU64, UnixMillis>>),
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<Times>() == 24);

impl Default for Times {
    fn default() -> Self {
        Self::Few(Vec::new())
    }
}

impl Times {
    /// The most that are held as an array.
    const FEW: usize = 16;
    /// How many an array gets room for at a time.
    const STEP: usize = 2;

    fn is_empty(&self) -> bool {
        match self {
            Self::Few(few) => few.is_empty(),
            Self::Many(many) => many.is_empty(),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Few(few) => few.len(),
            Self::Many(many) => many.len(),
        }
    }

    fn get(&self, hash: NonZeroU64) -> Option<UnixMillis> {
        match self {
            Self::Few(few) => {
                let i = few.binary_search_by_key(&hash, |&(h, _)| h).ok()?;
                Some(few[i].1)
            }
            Self::Many(many) => many.get(&hash).copied(),
        }
    }

    fn insert(&mut self, hash: NonZeroU64, at: UnixMillis) -> Option<UnixMillis> {
        let few = match self {
            Self::Few(few) => few,
            Self::Many(many) => return many.insert(hash, at),
        };

        match few.binary_search_by_key(&hash, |&(h, _)| h) {
            Ok(i) => return Some(std::mem::replace(&mut few[i].1, at)),
            Err(_) if few.len() == Self::FEW => {
                let mut many: BTreeMap<_, _> = few.drain(..).collect();
                many.insert(hash, at);
                *self = Self::Many(Box::new(many));
            }
            Err(i) => {
                if few.len() == few.capacity() {
                    few.reserve_exact(Self::STEP);
                }

                few.insert(i, (hash, at));
            }
        }

        None
    }

    fn remove(&mut self, hash: NonZeroU64) -> Option<UnixMillis> {
        match self {
            Self::Few(few) => {
                let i = few.binary_search_by_key(&hash, |&(h, _)| h).ok()?;
                let (_, at) = few.remove(i);

                if few.capacity() - few.len() > 2 * Self::STEP || few.is_empty() {
                    few.shrink_to_fit();
                }

                Some(at)
            }
            Self::Many(many) => {
                let at = many.remove(&hash)?;

                // Well below `FEW`, so as not to go back and forth.
                if many.len() <= Self::FEW / 2 {
                    *self = Self::Few(std::mem::take(&mut **many).into_iter().collect());
                }

                Some(at)
            }
        }
    }

    /// One of them, where `nth` is less than there are, and `random` picks it
    /// where counting would take long.
    fn pick(&self, nth: usize, random: u64) -> Option<NonZeroU64> {
        // One found after a random hash is more likely the wider the gap before
        // it; going on some steps evens that out.
        const STEPS: usize = 16;

        match self {
            Self::Few(few) => few.get(nth).map(|&(hash, _)| hash),
            Self::Many(many) if many.len() <= 4 * STEPS => many.keys().nth(nth).copied(),
            Self::Many(many) => {
                let from = NonZeroU64::new(random).unwrap_or(NonZeroU64::MIN);
                let hashes = many.range(from..).chain(many.iter());
                hashes.map(|(&hash, _)| hash).nth(nth % STEPS)
            }
        }
    }

    /// Those from `hash` on.
    fn from(&self, hash: NonZeroU64) -> impl Iterator<Item = (NonZeroU64, UnixMillis)> {
        let (few, many) = match self {
            Self::Few(few) => (&few[few.partition_point(|&(h, _)| h < hash)..], None),
            Self::Many(many) => (&[][..], Some(many.range(hash..))),
        };
        let many = many.into_iter().flatten().map(|(&hash, &at)| (hash, at));
        few.iter().copied().chain(many)
    }
}

/// When keys expire, for those that do.
#[derive(Default)]
pub struct Expiries {
    /// Made at the first insert.
    slots: Vec<Times>,
    used: BTreeSet<Slot>,
    counts: SlotCounts,
    len: usize,
}

impl Expiries {
    /// About what one takes, for `MEMORY USAGE`.
    pub const SIZE: usize = 26;

    /// How many keys expire.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether none does.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// When the key at `place` expires, if it does.
    pub fn get(&self, place: Place) -> Option<UnixMillis> {
        let times = self.slots.get(place.slot.index())?;
        times.get(place.hash)
    }

    /// Sets when it expires, returning what was set before.
    pub fn insert(&mut self, place: Place, at: UnixMillis) -> Option<UnixMillis> {
        if self.slots.is_empty() {
            self.slots.resize_with(SLOTS, Times::default);
        }

        let times = &mut self.slots[place.slot.index()];

        if times.is_empty() {
            self.used.insert(place.slot);
        }

        let old = times.insert(place.hash, at);

        if old.is_none() {
            self.len += 1;
            self.counts.add(place.slot);
        }

        old
    }

    /// Makes it stay, returning when it would have expired.
    pub fn remove(&mut self, place: Place) -> Option<UnixMillis> {
        let times = self.slots.get_mut(place.slot.index())?;
        let old = times.remove(place.hash)?;
        self.len -= 1;
        self.counts.take(place.slot);

        if times.is_empty() {
            self.used.remove(&place.slot);
        }

        Some(old)
    }

    /// Some key that expires, picked by `random`, each about as likely.
    pub fn random(&self, random: u64) -> Option<Place> {
        let nth = random.checked_rem(self.len as u64)?;
        let (slot, nth) = self.counts.find(nth as usize);
        // Not the same draw again, which already chose the slot.
        let hash = self.slots[slot.index()].pick(nth, random.rotate_left(32))?;
        Some(Place { slot, hash })
    }

    /// Adds `many` keys that expire to `found`, for choosing among them, from as
    /// few slots as hold that many. With fewer keys, some come again.
    pub fn sample(
        &self,
        many: usize,
        mut draw: impl FnMut() -> u64,
        found: &mut Vec<(Place, UnixMillis)>,
    ) {
        let mut left = many;

        while left > 0
            && let Some(nth) = draw().checked_rem(self.len as u64)
        {
            let (slot, nth) = self.counts.find(nth as usize);
            let times = &self.slots[slot.index()];
            let Some(first) = times.pick(nth, draw()) else {
                return;
            };
            let count = left.min(times.len());
            let near = times.from(first).chain(times.from(NonZeroU64::MIN));
            found.extend(
                near.take(count)
                    .map(|(hash, at)| (Place { slot, hash }, at)),
            );
            left -= count;
        }
    }

    /// Up to `count` from the place `from` on, or from the start, and the place
    /// to go on from unless that was the last. A place keeps its meaning when
    /// others come and go.
    pub fn some(
        &self,
        from: Option<Place>,
        count: usize,
    ) -> (Vec<(Place, UnixMillis)>, Option<Place>) {
        let from = from.unwrap_or(Place::new(Slot::FIRST, 0));
        let mut found = self.used.range(from.slot..).flat_map(|&slot| {
            let first = if slot == from.slot {
                from.hash
            } else {
                NonZeroU64::MIN
            };
            let times = self.slots[slot.index()].from(first);
            times.map(move |(hash, at)| (Place { slot, hash }, at))
        });
        let taken = found.by_ref().take(count).collect();
        (taken, found.next().map(|(place, _)| place))
    }

    /// Loads what looking up each of `places` reads first.
    pub fn prefetch(&self, places: &[Place]) {
        if self.is_empty() {
            return;
        }

        for place in places {
            prefetch(&raw const self.slots[place.slot.index()]);
        }

        for place in places {
            if let Times::Few(few) = &self.slots[place.slot.index()] {
                prefetch(few.as_ptr());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eviction::Rng;

    #[test]
    fn a_sample_is_as_large_as_asked_and_fair() {
        let mut rng = Rng::default();

        // One slot with few, one with many, and all over.
        for (slots, count) in [(1, 3), (1, 200), (100, 300)] {
            let mut expiries = Expiries::default();
            let mut drawn = BTreeMap::new();

            for i in 0..count {
                let place = Place::new(Slot::wrapping(i % slots), rng.draw());
                expiries.insert(place, UnixMillis::saturating(i));
                drawn.insert(i, 0);
            }

            for _ in 0..count * 40 {
                let mut found = Vec::new();
                expiries.sample(5, || rng.draw(), &mut found);
                assert_eq!(found.len(), 5);

                for (place, at) in found {
                    assert_eq!(expiries.get(place), Some(at));
                    *drawn.get_mut(&at.get()).unwrap() += 1;
                }
            }

            // 200 each, give or take what chance makes likely.
            let fair = drawn.values().all(|n| (60..500).contains(n));
            assert!(fair, "{slots} {count} {drawn:?}");
        }

        let mut found = Vec::new();
        Expiries::default().sample(5, || rng.draw(), &mut found);
        assert!(found.is_empty());
    }

    #[test]
    fn times_agree_with_a_sorted_map() {
        let mut rng = Rng::default();
        let (mut times, mut model) = (Times::default(), BTreeMap::new());
        let (mut switches, mut was_few) = (0, true);

        // More come than go, and then the other way round, over and over.
        for step in 0..20_000_u64 {
            let hash = NonZeroU64::new(rng.draw() % 40 + 1).unwrap();

            if (rng.draw() % 8 == 0) != (step / 500 % 2 == 0) {
                let at = UnixMillis::saturating(step);
                assert_eq!(times.insert(hash, at), model.insert(hash, at));
            } else {
                assert_eq!(times.remove(hash), model.remove(&hash));
            }

            let asked = NonZeroU64::new(rng.draw() % 40 + 1).unwrap();
            assert_eq!(times.get(asked), model.get(&asked).copied());
            assert_eq!(times.is_empty(), model.is_empty());
            assert!(
                times
                    .from(asked)
                    .eq(model.range(asked..).map(|(&h, &at)| (h, at)))
            );
            let few = matches!(times, Times::Few(_));
            switches += usize::from(few != was_few);
            was_few = few;
        }

        assert!(switches > 10);
    }

    #[test]
    fn walking_visits_each_once_and_goes_on_after_changes() {
        let mut expiries = Expiries::default();
        let mut rng = Rng::default();
        let at = UnixMillis::saturating(1);
        let places: BTreeSet<Place> = (0..3000)
            .map(|_| Place::new(Slot::wrapping(rng.draw() % 50), rng.draw()))
            .collect();

        for &place in &places {
            expiries.insert(place, at);
        }

        let (mut seen, mut from) = (Vec::new(), None);

        loop {
            let (some, next) = expiries.some(from, 7);
            seen.extend(some.iter().map(|&(place, _)| place));
            // What was seen may go meanwhile, which moves the others.
            some.iter().step_by(2).for_each(|&(place, _)| {
                expiries.remove(place);
            });
            from = next;

            if from.is_none() {
                break;
            }
        }

        assert!(seen.iter().eq(&places));
        assert!((0..100).all(|_| places.contains(&expiries.random(rng.draw()).unwrap())));

        for &place in &places {
            expiries.remove(place);
        }

        assert!(expiries.is_empty() && expiries.random(5).is_none());
        assert_eq!(expiries.some(None, 5), (Vec::new(), None));
    }
}
