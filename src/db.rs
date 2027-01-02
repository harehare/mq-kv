//! The keyspace: values, expiry times and lazy and active expiration.

use crate::cluster::Slots;
use crate::command::markdown::Deferral;
use crate::expiry::{Expiries, Place};
use crate::resp::BulkLimit;
use crate::slot::Slot;
use crate::time::UnixMillis;
use crate::time::{Instant, SystemTime, UNIX_EPOCH};
use std::time::Duration;

mod databases;
mod value;

pub use databases::{Databases, DbIndex, DbSet};
pub use value::{End, Hash, Object, Score, Type, Value};

use crate::eviction::{Access, Rng};
use crate::keyspace::Keyspace;

/// A binary-safe string.
pub type Bytes = Vec<u8>;

const EXPIRE_SAMPLE: usize = 20;
/// A cycle goes on while more than 1 in this many of a sample had expired, so
/// about that share may take up memory after its time. As in Valkey.
const STALE_SHARE: usize = 10;

/// Milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// What a cycle of removing what has expired came to.
#[derive(Debug, PartialEq)]
pub struct Swept<T> {
    /// What was removed.
    pub removed: Vec<T>,
    /// Whether it stopped for lack of time, with likely much left.
    pub more: bool,
}

/// How often keys that were asked for were there.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct Lookups {
    /// Whether what runs now counts.
    pub counting: bool,
    /// Those that were there.
    pub hits: u64,
    /// Those that were not.
    pub misses: u64,
}

impl Lookups {
    /// Counts one, if what runs now counts.
    pub fn note(&mut self, found: bool) {
        // Without a branch, as every `GET` comes here.
        self.hits += u64::from(self.counting && found);
        self.misses += u64::from(self.counting && !found);
    }
}

/// What a command came upon, told of with the `n` and `m` notification flags.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Came {
    /// A key that was not there was made.
    Made,
    /// A key that was asked for was not there.
    Missed,
}

/// What of `Came` is recorded, while someone is to be told.
#[derive(Default)]
pub struct Heard(Option<Vec<(Came, Bytes)>>);

impl Heard {
    /// Starts recording afresh.
    pub fn listen(&mut self) {
        self.0 = Some(Vec::new());
    }

    /// Records one, if listening.
    pub fn note(&mut self, came: Came, key: &[u8]) {
        if let Some(list) = &mut self.0 {
            list.push((came, key.to_vec()));
        }
    }

    /// What was recorded, ending it.
    pub fn take(&mut self) -> Vec<(Came, Bytes)> {
        self.0.take().unwrap_or_default()
    }
}

/// What happens to a key whose time has passed when a command comes to it.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub enum Due {
    /// It is deleted.
    #[default]
    Remove,
    /// It is not there for this command, but stays. For reads in import mode.
    Hide,
    /// It is there. For the source that a server imports from.
    Keep,
}

/// Where what is removed all at once is freed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Freeing {
    /// Before going on.
    Now,
    /// On another thread. It counts towards `maxmemory` until it is freed.
    Later,
}

/// The data set of one database.
#[derive(Default)]
pub struct Db {
    /// What becomes of expired keys for what runs now.
    pub due: Due,
    /// Hidden from what runs now.
    parked: Vec<(Bytes, Object, UnixMillis)>,
    /// Keys and their values.
    pub dict: Keyspace<Object>,
    /// Randomness for sampling.
    pub rng: Rng,
    /// Only of keys that are in `dict`.
    expiries: Expiries,
    expire_cursor: Option<Place>,
    /// Hashes that may have fields with an expiry. Stale names are dropped when
    /// they are next looked at.
    field_keys: Keyspace<()>,
    field_cursor: u64,
    /// Keys removed because their time passed.
    pub expired: u64,
    /// Of the keys that commands asked for.
    pub lookups: Lookups,
    /// For the notifications that are not of a command's changes.
    pub heard: Heard,
    /// Whether what runs now does not count as a use of the keys.
    pub unseen: bool,
    /// Whether what runs now may leave what takes long for later.
    pub deferral: Deferral,
    /// How long what runs now may make a string.
    pub max_bulk: BulkLimit,
    /// Slots whose keys are still arriving from another server of a cluster.
    /// They are not this one's yet, so they are neither listed nor counted.
    pub incoming: Option<Slots>,
}

impl Db {
    /// An empty data set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `key` is among those that are listed.
    pub fn lists(&self, key: &[u8]) -> bool {
        self.incoming
            .as_ref()
            .is_none_or(|slots| !slots.has(Slot::of(key)))
    }

    /// How many keys are listed.
    pub fn listed_len(&self) -> usize {
        let hidden = self.incoming.as_ref().map_or(0, |incoming| {
            incoming.iter().map(|slot| self.dict.slot_len(slot)).sum()
        });
        self.dict.len() - hidden
    }

    /// Loads what commands on `keys` will read. Changes nothing.
    pub fn prefetch(&self, keys: &[&[u8]]) {
        self.dict.prefetch(keys);

        if !self.expiries.is_empty() {
            let places: Vec<_> = keys.iter().map(|key| self.dict.place(key)).collect();
            self.expiries.prefetch(&places);
        }
    }

    /// When `key` expires, if it does.
    pub fn expiry(&self, key: &[u8]) -> Option<UnixMillis> {
        // Skips hashing where nothing expires.
        if self.expiries.is_empty() {
            return None;
        }

        self.expiries.get(self.dict.place(key))
    }

    /// Sets when `key`, which must be there, expires.
    pub fn expire_at(&mut self, key: &[u8], at: UnixMillis) {
        debug_assert!(self.dict.peek(key).is_some(), "only a key can expire");
        self.expiries.insert(self.dict.place(key), at);
    }

    /// Makes `key` stay; false if it did not expire.
    pub fn persist(&mut self, key: &[u8]) -> bool {
        !self.expiries.is_empty() && self.expiries.remove(self.dict.place(key)).is_some()
    }

    /// How many keys expire.
    pub fn expiring(&self) -> usize {
        self.expiries.len()
    }

    /// How many hashes have fields that expire.
    pub fn expiring_hashes(&self) -> usize {
        self.field_keys.len()
    }

    /// Some key that expires, picked by `random`.
    pub fn random_expiring(&self, random: u64) -> Option<&[u8]> {
        self.dict.name_of(self.expiries.random(random)?)
    }

    /// Adds `many` keys that expire, and when, to `found`, picked at random.
    pub fn sample_expiring(&mut self, many: usize, found: &mut Vec<(Place, UnixMillis)>) {
        let rng = &mut self.rng;
        self.expiries.sample(many, || rng.draw(), found);
    }

    /// Whether `key` has an expiry at or before `now`.
    pub fn is_expired(&self, key: &[u8], now: u64) -> bool {
        self.due != Due::Keep && self.expiry(key).is_some_and(|at| at.is_due(now))
    }

    /// Deletes `key`, returning what it held.
    pub fn remove(&mut self, key: &[u8]) -> Option<Value> {
        self.persist(key);
        self.field_keys.remove(key);
        self.dict.remove(key).map(|o| o.value)
    }

    /// The value of `key`, whether or not it has expired.
    pub fn value(&self, key: &[u8]) -> Option<&Value> {
        self.dict.peek(key).map(|o| &o.value)
    }

    /// Sets `key`, dropping any expiry.
    pub fn set(&mut self, key: &[u8], value: Value, now: u64) {
        self.set_until(key, value, None, now);
    }

    /// Replaces what is at `key` with `value`, or removes it if there is none, and
    /// tells whether something was there. A key that stays is not one that is
    /// used any less for it.
    pub fn store(&mut self, key: &[u8], value: Option<Value>, now: u64) -> bool {
        match value {
            Some(value) => {
                let existed = self.dict.peek(key).is_some();
                self.set(key, value, now);
                existed
            }
            None => self.remove(key).is_some(),
        }
    }

    /// Hides `key` from the command that runs, until `unpark`.
    pub(crate) fn park(&mut self, key: &[u8]) {
        let at = self.expiry(key);
        self.persist(key);

        if let (Some(object), Some(at)) = (self.dict.remove(key), at) {
            self.parked.push((key.to_vec(), object, at));
        }
    }

    /// Brings back what was hidden.
    pub(crate) fn unpark(&mut self) {
        for (key, object, at) in std::mem::take(&mut self.parked) {
            if self.dict.peek(&key).is_none() {
                if matches!(&object.value, Value::Hash(h) if h.is_volatile()) {
                    self.field_keys.insert(&key, ());
                }

                self.dict.insert(&key, object);
                self.expiries.insert(self.dict.place(&key), at);
            }
        }
    }

    /// Sets `key`, and when it expires if it is to.
    pub fn set_until(&mut self, key: &[u8], value: Value, at: Option<UnixMillis>, now: u64) {
        // Replaced at once: removing the old time first would be a second search.
        match at {
            Some(at) => {
                self.expiries.insert(self.dict.place(key), at);
            }
            None => {
                self.persist(key);
            }
        }

        if matches!(&value, Value::Hash(h) if h.is_volatile()) {
            self.field_keys.insert(key, ());
        }

        let access = Access::new(now);
        let rng = &mut self.rng;
        let mut made = true;
        // How often a key is used is not forgotten when it is written again.
        self.dict
            .insert_over(key, Object { value, access }, |new, old| {
                made = false;
                new.access = old.access;
                new.access.touch(now, rng);
            });

        if made {
            self.heard.note(Came::Made, key);
        }
    }

    /// Deletes every key.
    pub fn clear(&mut self, freeing: Freeing) {
        let (expired, lookups, due) = (self.expired, self.lookups, self.due);
        let heard = std::mem::take(&mut self.heard);
        let old = std::mem::take(self);
        self.heard = heard;

        if freeing == Freeing::Later && !old.dict.is_empty() {
            crate::lazyfree::send(old);
        }

        self.due = due;
        self.expired = expired;
        self.lookups = lookups;
    }

    /// Removes expired keys for about `budget`.
    pub fn expire_cycle(&mut self, now: u64, budget: Duration) -> Swept<Bytes> {
        let start = Instant::now();
        let mut removed = Vec::new();

        loop {
            let (some, next) = self.expiries.some(self.expire_cursor, EXPIRE_SAMPLE);
            let seen = some.len();
            let mut expired = 0;
            self.expire_cursor = next;

            for (place, _) in some.into_iter().filter(|(_, at)| at.is_due(now)) {
                expired += 1;

                let Some(key) = self.dict.name_of(place).map(<[u8]>::to_vec) else {
                    debug_assert!(false, "an expiry without its key");
                    self.expiries.remove(place);
                    continue;
                };

                self.remove(&key);
                removed.push(key);
                self.expired += 1;
            }

            let more = expired * STALE_SHARE > seen;

            if !more || start.elapsed() >= budget {
                return Swept { removed, more };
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

    /// Removes expired fields for about `budget`, with the key of each hash.
    pub fn field_expire_cycle(&mut self, now: u64, budget: Duration) -> Swept<(Bytes, Vec<Bytes>)> {
        let start = Instant::now();
        let mut removed = Vec::new();

        loop {
            let mut keys = Vec::new();

            for _ in 0..EXPIRE_SAMPLE * 10 {
                self.field_cursor = self
                    .field_keys
                    .scan(self.field_cursor, |k, ()| keys.push(k.to_vec()));

                if keys.len() >= EXPIRE_SAMPLE || self.field_cursor == 0 {
                    break;
                }
            }

            let (seen, mut stale) = (keys.len(), 0);

            for key in keys {
                let due = self.expire_fields(&key, now);

                if !matches!(self.value(&key), Some(Value::Hash(h)) if h.is_volatile()) {
                    self.field_keys.remove(&key);
                }

                if !due.is_empty() {
                    stale += 1;
                    removed.push((key, due));
                }

                // One hash can take long. The rest are met again later.
                if start.elapsed() >= budget {
                    return Swept {
                        removed,
                        more: stale > 0,
                    };
                }
            }

            // As for keys.
            if stale * STALE_SHARE <= seen {
                return Swept {
                    removed,
                    more: false,
                };
            }
        }
    }

    /// Spends up to `budget` on unfinished rehashes.
    pub fn rehash_for(&mut self, budget: Duration) {
        self.dict.rehash_for(budget);
        self.field_keys.rehash_for(budget);
    }
}
