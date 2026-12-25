//! The keyspace: values, expiry times and lazy and active expiration.

use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::collections::{Set, SortedSet, Table};
use crate::eviction::{Access, Rng};
use crate::keyspace::Keyspace;
use crate::list::List;
use crate::text::{Field, Str};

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

/// Fields and values, where a field may have its own expiry.
#[derive(Clone, Default)]
pub struct Hash {
    fields: Table<Field>,
    /// Only while some field has an expiry.
    expiries: Option<Box<Expiries>>,
}

#[derive(Clone)]
struct Expiries {
    /// Absolute times in ms, only for fields that have one.
    times: HashMap<Bytes, u64>,
    /// No field expires before this, so that reads can skip looking.
    earliest: u64,
}

impl Hash {
    /// Stores a value, dropping the field's expiry. True if the field is new.
    pub fn insert(&mut self, field: &[u8], value: &[u8]) -> bool {
        self.persist(field);
        self.fields.insert(field, value)
    }

    /// Stores a value, keeping the field's expiry.
    pub fn update(&mut self, field: &[u8], value: &[u8]) {
        self.fields.insert(field, value);
    }

    /// Removes a field; false if there was none.
    pub fn remove(&mut self, field: &[u8]) -> bool {
        self.persist(field);
        self.fields.remove(field)
    }

    /// The value of a field.
    pub fn get(&self, field: &[u8]) -> Option<&[u8]> {
        self.fields.get(field)
    }

    /// Whether the field exists.
    pub fn contains_key(&self, field: &[u8]) -> bool {
        self.fields.contains(field)
    }

    /// Number of fields.
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// Whether there are no fields.
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// The table of fields, for scanning.
    pub fn table(&self) -> &Table<Field> {
        &self.fields
    }

    /// Fields and values, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.fields.iter()
    }

    /// When the field expires, if it does.
    pub fn expiry(&self, field: &[u8]) -> Option<u64> {
        self.expiries.as_ref()?.times.get(field).copied()
    }

    /// Sets the expiry of an existing field.
    pub fn expire_at(&mut self, field: &[u8], at: u64) {
        if self.fields.contains(field) {
            let expiries = self.expiries.get_or_insert_with(|| {
                Box::new(Expiries {
                    times: HashMap::new(),
                    earliest: at,
                })
            });
            expiries.earliest = expiries.earliest.min(at);
            expiries.times.insert(field.to_vec(), at);
        }
    }

    /// Removes the field's expiry; false if it had none.
    pub fn persist(&mut self, field: &[u8]) -> bool {
        let Some(expiries) = &mut self.expiries else {
            return false;
        };
        let had = expiries.times.remove(field).is_some();

        if expiries.times.is_empty() {
            self.expiries = None;
        }

        had
    }

    /// Whether any field has an expiry.
    pub fn is_volatile(&self) -> bool {
        self.expiries.is_some()
    }

    /// Removes the fields whose time has passed, returning them.
    pub fn take_expired(&mut self, now: u64) -> Vec<Bytes> {
        let Some(expiries) = self.expiries.as_ref().filter(|e| now >= e.earliest) else {
            return Vec::new();
        };

        let due: Vec<Bytes> = expiries
            .times
            .iter()
            .filter(|&(_, &at)| at <= now)
            .map(|(field, _)| field.clone())
            .collect();

        for field in &due {
            self.remove(field);
        }

        if let Some(expiries) = &mut self.expiries {
            expiries.earliest = expiries.times.values().copied().min().unwrap_or(0);
        }

        due
    }
}

/// What a key holds. Collections are boxed, as every key pays for the largest.
#[derive(Clone)]
pub enum Value {
    /// A string.
    Str(Str),
    /// A hash.
    Hash(Box<Hash>),
    /// A list.
    List(Box<List>),
    /// A set.
    Set(Box<Set>),
    /// A sorted set.
    ZSet(Box<SortedSet>),
    /// A Markdown document.
    Markdown(Box<crate::markdown::Document>),
    /// Agent memory.
    Memory(Box<crate::recall::Memory>),
}

const _: () = assert!(size_of::<Object>() == 32);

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
    /// Hashes that may have fields with an expiry. Stale names are dropped when
    /// they are next looked at.
    field_keys: Keyspace<()>,
    field_cursor: u64,
    /// Keys removed because their time passed.
    pub expired: u64,
}

impl Db {
    /// An empty data set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Loads what commands on `keys` will read. Changes nothing.
    pub fn prefetch(&self, keys: &[&[u8]]) {
        self.dict.prefetch(keys);
        self.expires.prefetch(keys);
    }

    /// Whether `key` has an expiry at or before `now`.
    pub fn is_expired(&self, key: &[u8], now: u64) -> bool {
        self.expires.peek(key).is_some_and(|&at| at <= now)
    }

    /// Deletes `key`, returning what it held.
    pub fn remove(&mut self, key: &[u8]) -> Option<Value> {
        self.expires.remove(key);
        self.field_keys.remove(key);
        self.dict.remove(key).map(|o| o.value)
    }

    /// The value of `key`, whether or not it has expired.
    pub fn value(&self, key: &[u8]) -> Option<&Value> {
        self.dict.peek(key).map(|o| &o.value)
    }

    /// Sets `key`, dropping any expiry.
    pub fn set(&mut self, key: &[u8], value: Value, now: u64) {
        self.expires.remove(key);

        if matches!(&value, Value::Hash(h) if h.is_volatile()) {
            self.field_keys.insert(key, ());
        }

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
                        due.push(k.to_vec());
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

    /// Notes that the hash at `key` has a field with an expiry.
    pub fn watch_fields(&mut self, key: &[u8]) {
        self.field_keys.insert(key, ());
    }

    /// Removes the fields of the hash at `key` whose time has passed, and the
    /// key if none are left.
    pub fn expire_fields(&mut self, key: &[u8], now: u64) -> Vec<Bytes> {
        // Few keys have fields that expire, and this is asked of every key used:
        // those without are not looked up twice.
        if self.field_keys.peek(key).is_none() {
            return Vec::new();
        }

        let Some(Value::Hash(hash)) = self.dict.get_mut(key).map(|o| &mut o.value) else {
            return Vec::new();
        };
        let due = hash.take_expired(now);

        // A hash just created is empty too, so only one emptied here goes.
        if !due.is_empty() && hash.is_empty() {
            self.remove(key);
        }

        due
    }

    /// Looks at some hashes with expiring fields for about `budget`, returning
    /// the fields removed from each.
    pub fn field_expire_cycle(&mut self, now: u64, budget: Duration) -> Vec<(Bytes, Vec<Bytes>)> {
        let start = Instant::now();
        let mut keys = Vec::new();

        for _ in 0..EXPIRE_SAMPLE * 10 {
            self.field_cursor = self
                .field_keys
                .scan(self.field_cursor, |k, ()| keys.push(k.to_vec()));

            if keys.len() >= EXPIRE_SAMPLE || self.field_cursor == 0 {
                break;
            }
        }

        let mut removed = Vec::new();

        for key in keys {
            let due = self.expire_fields(&key, now);

            if !due.is_empty() {
                removed.push((key.clone(), due));
            }

            if !matches!(self.value(&key), Some(Value::Hash(h)) if h.is_volatile()) {
                self.field_keys.remove(&key);
            }

            if start.elapsed() >= budget {
                break;
            }
        }

        removed
    }

    /// Spends up to `budget` on unfinished rehashes.
    pub fn rehash_for(&mut self, budget: Duration) {
        self.dict.rehash_for(budget);
        self.expires.rehash_for(budget);
        self.field_keys.rehash_for(budget);
    }
}
