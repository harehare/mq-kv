//! The keyspace: values, expiry times and lazy and active expiration.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::eviction::{Access, Rng};
use crate::keyspace::Keyspace;

/// A binary-safe string.
pub type Bytes = Vec<u8>;

const EXPIRE_SAMPLE: usize = 20;

/// Milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// A finite or infinite score with a total order.
#[derive(Clone, Copy, PartialEq)]
pub struct Score(pub f64);

impl Eq for Score {}

impl Ord for Score {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Which end of a sorted set to take from.
#[derive(Debug, Clone, Copy)]
pub enum End {
    /// The lowest scores.
    Lowest,
    /// The highest scores.
    Highest,
}

/// Members ordered by score.
#[derive(Default)]
pub struct SortedSet {
    scores: HashMap<Bytes, Score>,
    order: BTreeSet<(Score, Bytes)>,
}

impl SortedSet {
    /// Returns `true` if `member` is new.
    pub fn insert(&mut self, member: Bytes, score: f64) -> bool {
        // -0.0 sorts apart from 0.0 under `total_cmp`.
        let score = Score(if score == 0.0 { 0.0 } else { score });
        let old = self.scores.insert(member.clone(), score);

        if let Some(old) = old {
            self.order.remove(&(old, member.clone()));
        }

        self.order.insert((score, member));
        old.is_none()
    }

    /// Removes a member; false if there was none.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self.scores.remove(member) {
            Some(score) => self.order.remove(&(score, member.to_vec())),
            None => false,
        }
    }

    /// The score of a member.
    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).map(|s| s.0)
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        self.scores.len()
    }

    /// Whether there are no members.
    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    /// Members from the lowest score to the highest.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Bytes, f64)> {
        self.order.iter().map(|(s, m)| (m, s.0))
    }

    /// Members between two scores, lowest first.
    pub fn by_score(
        &self,
        min: Bound<f64>,
        max: Bound<f64>,
    ) -> impl Iterator<Item = (&Bytes, f64)> {
        let (from, above) = match min {
            Bound::Included(v) => (v, false),
            Bound::Excluded(v) => (v, true),
            Bound::Unbounded => (f64::NEG_INFINITY, false),
        };

        // -0.0 is stored as 0.0.
        let from = Score(if from == 0.0 { 0.0 } else { from });
        self.order
            .range((from, Bytes::new())..)
            .map(|(s, m)| (m, s.0))
            .skip_while(move |&(_, s)| above && s <= from.0)
            .take_while(move |&(_, s)| match max {
                Bound::Included(v) => s <= v,
                Bound::Excluded(v) => s < v,
                Bound::Unbounded => true,
            })
    }

    /// Removes up to `count` members from one end.
    pub fn pop(&mut self, count: usize, end: End) -> Vec<(Bytes, f64)> {
        let mut popped = Vec::new();

        while popped.len() < count {
            let next = match end {
                End::Lowest => self.order.pop_first(),
                End::Highest => self.order.pop_last(),
            };

            let Some((score, member)) = next else {
                break;
            };

            self.scores.remove(&member);
            popped.push((member, score.0));
        }

        popped
    }
}

/// What a key holds.
pub enum Value {
    /// A string.
    Str(Bytes),
    /// A hash.
    Hash(HashMap<Bytes, Bytes>),
    /// A list.
    List(VecDeque<Bytes>),
    /// A set.
    Set(HashSet<Bytes>),
    /// A sorted set.
    ZSet(SortedSet),
    /// A Markdown document.
    Markdown(Box<crate::markdown::Document>),
    /// Agent memory.
    Memory(Box<crate::recall::Memory>),
}

impl Value {
    /// The name `TYPE` replies with.
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Str(_) => "string",
            Self::Hash(_) => "hash",
            Self::List(_) => "list",
            Self::Set(_) => "set",
            Self::ZSet(_) => "zset",
            Self::Markdown(_) => "markdown",
            Self::Memory(_) => "memory",
        }
    }

    /// Whether this is a collection with nothing left in it.
    pub fn is_empty_collection(&self) -> bool {
        match self {
            Self::Str(_) | Self::Markdown(_) => false,
            Self::Memory(m) => m.is_empty(),
            Self::Hash(h) => h.is_empty(),
            Self::List(l) => l.is_empty(),
            Self::Set(s) => s.is_empty(),
            Self::ZSet(z) => z.is_empty(),
        }
    }
}

/// A value and what eviction needs to know about it.
pub struct Object {
    /// The value itself.
    pub value: Value,
    /// Use of the key, for eviction.
    pub access: Access,
}

/// The data set.
#[derive(Default)]
pub struct Db {
    /// Keys and their values.
    pub dict: Keyspace<Object>,
    /// Randomness for sampling.
    pub rng: Rng,
    /// Absolute expiry in ms, only for keys that have one.
    pub expires: Keyspace<u64>,
    expire_cursor: u64,
    /// Keys removed because their time passed.
    pub expired: u64,
}

impl Db {
    /// An empty data set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `key` has an expiry at or before `now`.
    pub fn is_expired(&self, key: &[u8], now: u64) -> bool {
        self.expires.peek(key).is_some_and(|&at| at <= now)
    }

    /// Deletes `key`, returning what it held.
    pub fn remove(&mut self, key: &[u8]) -> Option<Value> {
        self.expires.remove(key);
        self.dict.remove(key).map(|o| o.value)
    }

    /// The value of `key`, whether or not it has expired.
    pub fn value(&self, key: &[u8]) -> Option<&Value> {
        self.dict.peek(key).map(|o| &o.value)
    }

    /// Sets `key`, dropping any expiry.
    pub fn set(&mut self, key: Bytes, value: Value, now: u64) {
        self.expires.remove(key.as_slice());
        let access = Access::new(now);
        self.dict.insert(key, Object { value, access });
    }

    /// Deletes every key.
    pub fn clear(&mut self) {
        let expired = self.expired;
        *self = Self::default();
        self.expired = expired;
    }

    /// Removes expired keys for about `budget`, returning them.
    pub fn expire_cycle(&mut self, now: u64, budget: Duration) -> Vec<Bytes> {
        let start = Instant::now();
        let mut removed = Vec::new();

        loop {
            let (mut seen, mut due) = (0, Vec::new());

            for _ in 0..EXPIRE_SAMPLE * 10 {
                self.expire_cursor = self.expires.scan(self.expire_cursor, |k, &at| {
                    seen += 1;

                    if at <= now {
                        due.push(k.clone());
                    }
                });

                if seen >= EXPIRE_SAMPLE || self.expire_cursor == 0 {
                    break;
                }
            }

            let expired = due.len();

            for key in due {
                self.remove(&key);
                removed.push(key);
                self.expired += 1;
            }

            // Go on only while a good share of the sample was stale.
            if expired * 4 <= seen || start.elapsed() >= budget {
                return removed;
            }
        }
    }

    /// Spends up to `budget` on unfinished rehashes.
    pub fn rehash_for(&mut self, budget: Duration) {
        self.dict.rehash_for(budget);
        self.expires.rehash_for(budget);
    }
}
