//! The tables inside hashes, sets and sorted sets. A small one is a plain map
//! and is scanned in one reply; a large one can be scanned a part at a time.

use std::collections::HashMap;

use crate::db::Bytes;
use crate::dict::Dict;

/// The most entries a table holds before it becomes incrementally scannable.
pub const SMALL: usize = 128;

/// Byte strings mapped to values.
#[derive(Clone)]
pub enum Table<V> {
    /// Up to `SMALL` entries.
    Small(HashMap<Bytes, V>),
    /// Stays large even if it shrinks, so that a scan can go on.
    Large(Box<Dict<Bytes, V>>),
}

impl<V> Default for Table<V> {
    fn default() -> Self {
        Self::Small(HashMap::new())
    }
}

impl<V> Table<V> {
    /// Returns the previous value of `key`.
    pub fn insert(&mut self, key: Bytes, value: V) -> Option<V> {
        match self {
            Self::Small(map) => {
                let old = map.insert(key, value);

                if map.len() > SMALL {
                    let mut dict = Box::new(Dict::new());

                    for (key, value) in map.drain() {
                        dict.insert(key, value);
                    }

                    *self = Self::Large(dict);
                }

                old
            }
            Self::Large(dict) => dict.insert(key, value),
        }
    }

    /// Removes `key`, returning its value.
    pub fn remove(&mut self, key: &[u8]) -> Option<V> {
        match self {
            Self::Small(map) => map.remove(key),
            Self::Large(dict) => dict.remove(key),
        }
    }

    /// The value of `key`.
    pub fn get(&self, key: &[u8]) -> Option<&V> {
        match self {
            Self::Small(map) => map.get(key),
            Self::Large(dict) => dict.peek(key),
        }
    }

    /// Whether `key` is there.
    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.get(key).is_some()
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        match self {
            Self::Small(map) => map.len(),
            Self::Large(dict) => dict.len(),
        }
    }

    /// Whether there are no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Every entry once, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, &V)> {
        let (small, large) = match self {
            Self::Small(map) => (Some(map.iter()), None),
            Self::Large(dict) => (None, Some(dict.iter())),
        };
        small
            .into_iter()
            .flatten()
            .chain(large.into_iter().flatten())
    }

    /// Visits about `count` entries from `cursor` and returns the next cursor,
    /// 0 when done. Every entry present for the whole scan is visited, some
    /// perhaps twice.
    pub fn scan(&self, mut cursor: u64, count: usize, mut visit: impl FnMut(&Bytes, &V)) -> u64 {
        let dict = match self {
            Self::Small(map) => {
                map.iter().for_each(|(k, v)| visit(k, v));
                return 0;
            }
            Self::Large(dict) => dict,
        };
        let mut seen = 0;

        // Bounds the work on a sparse table.
        for _ in 0..count.saturating_mul(10) {
            cursor = dict.scan(cursor, |k, v| {
                seen += 1;
                visit(k, v);
            });

            if cursor == 0 || seen >= count {
                break;
            }
        }

        cursor
    }
}

/// Distinct byte strings.
#[derive(Clone, Default)]
pub struct Set(Table<()>);

impl Set {
    /// True if `member` is new.
    pub fn insert(&mut self, member: Bytes) -> bool {
        self.0.insert(member, ()).is_none()
    }

    /// False if there was no such member.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        self.0.remove(member).is_some()
    }

    /// Whether `member` is there.
    pub fn contains(&self, member: &[u8]) -> bool {
        self.0.contains_key(member)
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no members.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Keeps the members `keep` accepts.
    pub fn retain(&mut self, keep: impl Fn(&Bytes) -> bool) {
        let gone: Vec<Bytes> = self.iter().filter(|m| !keep(m)).cloned().collect();

        for member in gone {
            self.remove(&member);
        }
    }

    /// Every member once, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = &Bytes> {
        self.0.iter().map(|(member, ())| member)
    }

    /// The table behind the set, for scanning.
    pub fn table(&self) -> &Table<()> {
        &self.0
    }
}

impl Extend<Bytes> for Set {
    fn extend<I: IntoIterator<Item = Bytes>>(&mut self, members: I) {
        for member in members {
            self.insert(member);
        }
    }
}

impl FromIterator<Bytes> for Set {
    fn from_iter<I: IntoIterator<Item = Bytes>>(members: I) -> Self {
        let mut set = Self::default();

        set.extend(members);
        set
    }
}
