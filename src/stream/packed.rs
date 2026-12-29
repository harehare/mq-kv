//! A map kept as sorted runs of up to `RUN` entries. A tree of single entries
//! leaves its nodes about half full and links each of them; entries added in
//! order, as deliveries are, fill these runs and lie side by side.

use std::collections::{BTreeMap, VecDeque};
use std::ops::{Bound, Index, RangeBounds};

/// The most entries in one run.
const RUN: usize = 64;

/// A map from `K` to `V`, read in the order of its keys.
#[derive(Debug, Clone)]
pub struct Packed<K, V> {
    /// Each run sorted and not empty, under a key no higher than its first and
    /// higher than all those of the run before.
    runs: BTreeMap<K, VecDeque<(K, V)>>,
    len: usize,
}

impl<K, V> Default for Packed<K, V> {
    fn default() -> Self {
        Self {
            runs: BTreeMap::new(),
            len: 0,
        }
    }
}

/// Where `key` is in `run`, or else where it would go.
fn place<K: Ord, V>(run: &VecDeque<(K, V)>, key: &K) -> Result<usize, usize> {
    run.binary_search_by(|(k, _)| k.cmp(key))
}

impl<K: Ord + Copy, V> Packed<K, V> {
    /// How many entries there are.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The key of the run that `key` is in, if it is in any.
    fn run_of(&self, key: &K) -> Option<K> {
        self.runs.range(..=*key).next_back().map(|(&k, _)| k)
    }

    /// The value of `key`.
    pub fn get(&self, key: &K) -> Option<&V> {
        let (_, run) = self.runs.range(..=*key).next_back()?;
        run.get(place(run, key).ok()?).map(|(_, v)| v)
    }

    /// Whether `key` is there.
    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    /// Sets the value of `key`, returning what it had.
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        // One before every run joins the first, which takes its key.
        let at = match self.run_of(&key) {
            Some(at) => at,
            None => match self.runs.pop_first() {
                Some((_, run)) => {
                    self.runs.insert(key, run);
                    key
                }
                None => key,
            },
        };
        let run = self.runs.entry(at).or_default();
        let index = match place(run, &key) {
            Ok(index) => {
                return run
                    .get_mut(index)
                    .map(|e| std::mem::replace(&mut e.1, value));
            }
            Err(index) => index,
        };
        self.len += 1;

        if run.len() < RUN {
            run.insert(index, (key, value));
            return None;
        }

        // Past the end of a full run, a new one is begun, so that what comes
        // in order leaves them full. Otherwise it is split in halves.
        let mut rest = if index == RUN {
            VecDeque::new()
        } else {
            run.split_off(RUN / 2)
        };
        run.shrink_to_fit();

        if index <= run.len() && index < RUN {
            run.insert(index, (key, value));
        } else {
            rest.insert(index - run.len(), (key, value));
        }

        if let Some(&(first, _)) = rest.front() {
            self.runs.insert(first, rest);
        }

        None
    }

    /// Takes `key` out, returning its value.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let at = self.run_of(key)?;
        let run = self.runs.get_mut(&at)?;
        let index = place(run, key).ok()?;
        let (_, value) = run.remove(index)?;
        self.len -= 1;
        let left = run.len();

        if left == 0 {
            self.runs.remove(&at);
        } else if left < RUN / 2 {
            self.join(at);
        }

        Some(value)
    }

    /// Puts the run at `at`, less than half full, together with the one after
    /// it if both fit in one, and gives back room not used.
    fn join(&mut self, at: K) {
        let after = self.runs.range((Bound::Excluded(at), Bound::Unbounded));
        let next = after.map(|(&k, run)| (k, run.len())).next();
        let len = self.runs.get(&at).map_or(0, VecDeque::len);

        if let Some((next, more)) = next
            && len + more <= RUN
            && let Some(mut other) = self.runs.remove(&next)
            && let Some(run) = self.runs.get_mut(&at)
        {
            run.append(&mut other);
        } else if let Some(run) = self.runs.get_mut(&at)
            && run.capacity() >= 2 * len
        {
            // With some to spare, so as not to grow again at once.
            run.shrink_to(len + len / 4);
        }
    }

    /// The entries in the order of their keys.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> {
        self.runs.values().flatten().map(|(k, v)| (k, v))
    }

    /// The keys in order.
    pub fn keys(&self) -> impl DoubleEndedIterator<Item = &K> {
        self.iter().map(|(k, _)| k)
    }

    /// The values in the order of their keys.
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.iter().map(|(_, v)| v)
    }

    /// The first key, if there is one.
    pub fn first_key(&self) -> Option<&K> {
        self.keys().next()
    }

    /// The entries whose keys are in `range`, in order.
    pub fn range(&self, range: impl RangeBounds<K>) -> impl Iterator<Item = (&K, &V)> {
        let start = range.start_bound().cloned();
        let end = range.end_bound().cloned();
        // The run the start is in, and how far into it.
        let at = match start {
            Bound::Included(k) | Bound::Excluded(k) => self.run_of(&k),
            Bound::Unbounded => None,
        };
        let runs = match at {
            Some(at) => self.runs.range(at..),
            None => self.runs.range(..),
        };

        runs.flat_map(|(_, run)| run)
            .skip_while(move |(k, _)| match start {
                Bound::Included(start) => *k < start,
                Bound::Excluded(start) => *k <= start,
                Bound::Unbounded => false,
            })
            .take_while(move |(k, _)| match end {
                Bound::Included(end) => *k <= end,
                Bound::Excluded(end) => *k < end,
                Bound::Unbounded => true,
            })
            .map(|(k, v)| (k, v))
    }

    /// Bytes it takes on the heap, room not used included.
    pub fn heap_size(&self) -> usize {
        // A run is mostly full, and each has a place in the tree.
        let run = size_of::<(K, VecDeque<(K, V)>)>();
        self.len * size_of::<(K, V)>() + self.runs.len() * run
    }
}

impl<K: Ord + Copy, V> Index<&K> for Packed<K, V> {
    type Output = V;

    /// Panics if `key` is not there, as a map does.
    fn index(&self, key: &K) -> &V {
        self.get(key).expect("no entry found for key")
    }
}

impl<K: Ord + Copy, V> FromIterator<(K, V)> for Packed<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(entries: I) -> Self {
        let mut packed = Self::default();

        for (key, value) in entries {
            packed.insert(key, value);
        }

        packed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_agrees_with_a_tree_as_entries_come_and_go() {
        let mut state = 1_u64;
        let mut random = move |below: u64| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 33) % below
        };

        for keys in [50, 1_000, 20_000] {
            let (mut packed, mut tree) = (Packed::default(), BTreeMap::new());

            for step in 0..40_000_u64 {
                let key = random(keys);

                // Fills for a while, then empties.
                if random(10) < if step % 20_000 < 10_000 { 7 } else { 3 } {
                    assert_eq!(packed.insert(key, step), tree.insert(key, step));
                } else {
                    assert_eq!(packed.remove(&key), tree.remove(&key));
                }

                assert_eq!(packed.len(), tree.len());

                if step % 997 == 0 {
                    assert!(packed.iter().eq(tree.iter()));
                    let (a, b) = (random(keys), random(keys));
                    let (a, b) = (a.min(b), a.max(b) + 1);
                    assert!(packed.range(a..b).eq(tree.range(a..b)));
                    assert!(packed.range(a..=b).eq(tree.range(a..=b)));
                    assert!(packed.range(a..).eq(tree.range(a..)));
                    assert_eq!(packed.get(&a), tree.get(&a));

                    for (&at, run) in &packed.runs {
                        assert!(!run.is_empty() && run.len() <= RUN);
                        assert!(at <= run[0].0);
                    }
                }
            }
        }
    }

    #[test]
    fn entries_added_in_order_fill_the_runs() {
        let packed: Packed<u64, ()> = (0..6_400).map(|k| (k, ())).collect();
        assert_eq!(packed.runs.len(), 100);
        assert!(packed.runs.values().all(|run| run.capacity() == RUN));
    }
}
