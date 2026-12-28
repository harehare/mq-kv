//! Path hashes: paths, each with fields and values, kept in the order of their
//! bytes.

use std::collections::BTreeMap;
use std::ops::Bound;

use crate::db::{Bytes, Hash};
use crate::footprint::Samples;

/// Paths and the hash at each. A path with no field left is removed.
#[derive(Clone, Default)]
pub struct PathHash {
    paths: BTreeMap<Bytes, Hash>,
}

impl PathHash {
    /// How many paths there are.
    pub fn len(&self) -> usize {
        self.paths.len()
    }

    /// Whether there is no path.
    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }

    /// How many fields there are, under all paths. Visits each path.
    pub fn fields(&self) -> usize {
        self.paths.values().map(Hash::len).sum()
    }

    /// The hash at `path`.
    pub fn get(&self, path: &[u8]) -> Option<&Hash> {
        self.paths.get(path)
    }

    /// Stores the fields at `path`, creating it. `pairs` must not be empty.
    pub fn insert<'a>(&mut self, path: &[u8], pairs: impl Iterator<Item = (&'a [u8], &'a [u8])>) {
        if !self.paths.contains_key(path) {
            self.paths.insert(path.to_vec(), Hash::default());
        }

        if let Some(hash) = self.paths.get_mut(path) {
            for (field, value) in pairs {
                hash.insert(field, value);
            }
        }
    }

    /// Removes fields at `path`, and the path with the last one. The number
    /// removed.
    pub fn remove_fields(&mut self, path: &[u8], fields: &[Bytes]) -> usize {
        let Some(hash) = self.paths.get_mut(path) else {
            return 0;
        };
        let removed = fields.iter().filter(|field| hash.remove(field)).count();

        if hash.is_empty() {
            self.paths.remove(path);
        }

        removed
    }

    /// Removes a path. True if there was one.
    pub fn remove(&mut self, path: &[u8]) -> bool {
        self.paths.remove(path).is_some()
    }

    /// Removes every path that starts with `prefix`. The number removed.
    pub fn remove_under(&mut self, prefix: &[u8]) -> usize {
        let under: Vec<Bytes> = self
            .starting_with(prefix, None)
            .map(|(p, _)| p.to_vec())
            .collect();

        for path in &under {
            self.paths.remove(path);
        }

        under.len()
    }

    /// The paths that start with `prefix` and come after `after`, in order.
    pub fn starting_with<'a>(
        &'a self,
        prefix: &'a [u8],
        after: Option<&[u8]>,
    ) -> impl Iterator<Item = (&'a [u8], &'a Hash)> {
        let from = match after {
            Some(after) if after >= prefix => Bound::Excluded(after),
            _ => Bound::Included(prefix),
        };

        self.paths
            .range::<[u8], _>((from, Bound::Unbounded))
            .map(|(path, hash)| (path.as_slice(), hash))
            .take_while(move |(path, _)| path.starts_with(prefix))
    }

    /// The paths that `query` starts with and that are no longer than `longest`,
    /// the longest first.
    // Trying each prefix of the query would take the square of its length. This
    // goes down the paths in order instead, skipping to what is shared.
    pub fn prefixes_of<'a>(
        &'a self,
        query: &'a [u8],
        longest: usize,
    ) -> impl Iterator<Item = (&'a [u8], &'a Hash)> {
        let start = &query[..query.len().min(longest)];
        let mut bound = Some(Bound::Included(start));

        std::iter::from_fn(move || {
            loop {
                let upper = bound.take()?;
                let (path, hash) = self
                    .paths
                    .range::<[u8], _>((Bound::Unbounded, upper))
                    .next_back()?;
                let shared = path.iter().zip(query).take_while(|(a, b)| a == b).count();

                if shared == path.len() {
                    bound = Some(Bound::Excluded(path.as_slice()));
                    return Some((path.as_slice(), hash));
                }

                // What is shared is shorter than the path, so this goes down.
                bound = Some(Bound::Included(&query[..shared]));
            }
        })
    }

    /// Every path and its hash, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &Hash)> {
        self.paths
            .iter()
            .map(|(path, hash)| (path.as_slice(), hash))
    }

    /// Bytes it holds on the heap.
    pub fn heap_size(&self, samples: Samples) -> usize {
        let paths = self.paths.iter().map(|(path, hash)| {
            size_of::<(Bytes, Hash)>() + path.capacity() + hash.heap_size(samples)
        });
        samples.total(self.paths.len(), paths)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_are_those_that_trying_each_length_finds() {
        // Every string of up to four letters of two, stored or not by the bits of
        // a counter.
        let mut words = vec![Vec::new()];

        for length in 1..=4 {
            for n in 0..1 << length {
                words.push((0..length).map(|i| b"ab"[n >> i & 1]).collect());
            }
        }

        let mut seed = 1u64;

        for _ in 0..200 {
            let mut hash = PathHash::default();

            for word in &words {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);

                if seed >> 62 == 0 {
                    hash.insert(word, [(&b"f"[..], &b"v"[..])].into_iter());
                }
            }

            for query in &words {
                for longest in 0..5 {
                    let found: Vec<_> = hash.prefixes_of(query, longest).map(|(p, _)| p).collect();
                    let expected: Vec<_> = (0..=query.len().min(longest))
                        .rev()
                        .map(|n| &query[..n])
                        .filter(|p| hash.get(p).is_some())
                        .collect();
                    assert_eq!(found, expected, "{query:?} {longest}");
                }
            }
        }
    }
}
