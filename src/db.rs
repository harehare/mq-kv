//! The keyspace: values, expiry times and lazy and active expiration.

use crate::cluster::Slots;
use crate::expiry::{Expiries, Place};
use crate::footprint::Samples;
use crate::intset::integer;
use crate::slot::Slot;
use crate::time::UnixMillis;
use crate::time::{Instant, SystemTime, UNIX_EPOCH};
use std::collections::HashMap;
use std::time::Duration;

use crate::collections::{Set, SortedSet, Table, View};
use crate::eviction::{Access, Rng};
use crate::keyspace::Keyspace;
use crate::list::List;
use crate::pack::Pack;
use crate::pathhash::PathHash;
use crate::stream::Stream;
use crate::text::{Field, Str};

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
#[derive(Clone)]
pub enum Hash {
    /// Small, with no field that expires: just the packed fields, in the value.
    Small(Pack),
    /// Large, or with expiries.
    Full(Box<FullHash>),
}

impl Default for Hash {
    fn default() -> Self {
        Self::Small(Pack::default())
    }
}

/// What a hash holds once it is more than a pack.
#[derive(Clone, Default)]
pub struct FullHash {
    fields: Table<Field>,
    /// Only while some field has an expiry.
    expiries: Option<Box<FieldExpiries>>,
}

#[derive(Clone)]
struct FieldExpiries {
    /// Absolute times in ms, only for fields that have one.
    times: HashMap<Bytes, UnixMillis>,
    /// No field expires before this, so that reads can skip looking.
    earliest: UnixMillis,
}

impl Hash {
    fn view(&self) -> View<'_, Field> {
        match self {
            Self::Small(pack) => View::Small(pack),
            Self::Full(full) => match &full.fields {
                Table::Small(pack) => View::Small(pack),
                Table::Large(dict) => View::Large(dict),
            },
        }
    }

    /// Changes the fields, moving to the full form if they outgrow a pack.
    fn change<T>(&mut self, change: impl FnOnce(&mut Table<Field>) -> T) -> T {
        match self {
            Self::Full(full) => change(&mut full.fields),
            Self::Small(pack) => {
                let mut fields = Table::Small(std::mem::take(pack));
                let out = change(&mut fields);

                match fields {
                    Table::Small(changed) => *pack = changed,
                    large => {
                        *self = Self::Full(Box::new(FullHash {
                            fields: large,
                            expiries: None,
                        }));
                    }
                }

                out
            }
        }
    }

    fn expiries(&self) -> Option<&FieldExpiries> {
        match self {
            Self::Small(_) => None,
            Self::Full(full) => full.expiries.as_deref(),
        }
    }

    /// Stores a value, dropping the field's expiry. True if the field is new.
    pub fn insert(&mut self, field: &[u8], value: &[u8]) -> bool {
        self.persist(field);
        self.change(|fields| fields.insert(field, value))
    }

    /// Stores a value, keeping the field's expiry.
    pub fn update(&mut self, field: &[u8], value: &[u8]) {
        self.change(|fields| fields.insert(field, value));
    }

    /// Removes a field; false if there was none.
    pub fn remove(&mut self, field: &[u8]) -> bool {
        self.persist(field);
        self.change(|fields| fields.remove(field))
    }

    /// The value of a field.
    pub fn get(&self, field: &[u8]) -> Option<&[u8]> {
        self.view().get(field)
    }

    /// Whether the field exists.
    pub fn contains_key(&self, field: &[u8]) -> bool {
        self.get(field).is_some()
    }

    /// Number of fields.
    pub fn len(&self) -> usize {
        self.view().len()
    }

    /// Whether there are no fields.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Like `Table::scan`.
    pub fn scan(&self, cursor: u64, count: usize, visit: impl FnMut(&[u8], &[u8])) -> u64 {
        self.view().scan(cursor, count, visit)
    }

    /// Fields and values, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.view().iter()
    }

    /// Some field and its value, picked by `random`.
    pub fn random(&self, random: u64) -> Option<(&[u8], &[u8])> {
        self.view().random(random)
    }

    /// When the field expires, if it does.
    pub fn expiry(&self, field: &[u8]) -> Option<UnixMillis> {
        self.expiries()?.times.get(field).copied()
    }

    /// Sets the expiry of an existing field.
    pub fn expire_at(&mut self, field: &[u8], at: UnixMillis) {
        if self.contains_key(field) {
            if let Self::Small(pack) = self {
                *self = Self::Full(Box::new(FullHash {
                    fields: Table::Small(std::mem::take(pack)),
                    expiries: None,
                }));
            }

            let Self::Full(full) = self else {
                return;
            };
            let expiries = full.expiries.get_or_insert_with(|| {
                Box::new(FieldExpiries {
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
        let Self::Full(full) = self else {
            return false;
        };
        let Some(expiries) = &mut full.expiries else {
            return false;
        };
        let had = expiries.times.remove(field).is_some();

        if expiries.times.is_empty() {
            full.expiries = None;

            // Back to the form that takes less.
            if let Table::Small(pack) = &mut full.fields {
                *self = Self::Small(std::mem::take(pack));
            }
        }

        had
    }

    /// Whether any field has an expiry.
    pub fn is_volatile(&self) -> bool {
        self.expiries().is_some()
    }

    /// Removes the fields whose time has passed, returning them.
    pub fn take_expired(&mut self, now: u64) -> Vec<Bytes> {
        let Some(expiries) = self.expiries().filter(|e| e.earliest.is_due(now)) else {
            return Vec::new();
        };

        let due: Vec<Bytes> = expiries
            .times
            .iter()
            .filter(|&(_, &at)| at.is_due(now))
            .map(|(field, _)| field.clone())
            .collect();

        for field in &due {
            self.remove(field);
        }

        if let Self::Full(full) = self
            && let Some(expiries) = &mut full.expiries
        {
            expiries.earliest = expiries
                .times
                .values()
                .copied()
                .min()
                .unwrap_or(expiries.earliest);
        }

        due
    }
}

/// The type of a value, as `TYPE` names it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Type {
    /// A string.
    String,
    /// A hash.
    Hash,
    /// A list.
    List,
    /// A set.
    Set,
    /// A sorted set.
    ZSet,
    /// A stream.
    Stream,
    /// A Markdown document.
    Markdown,
    /// Agent memory.
    Memory,
    /// Paths, each with a hash.
    PathHash,
}

impl Type {
    const ALL: [Self; 9] = [
        Self::String,
        Self::Hash,
        Self::List,
        Self::Set,
        Self::ZSet,
        Self::Stream,
        Self::Markdown,
        Self::Memory,
        Self::PathHash,
    ];

    /// How it is spelled.
    pub fn name(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Hash => "hash",
            Self::List => "list",
            Self::Set => "set",
            Self::ZSet => "zset",
            Self::Stream => "stream",
            Self::Markdown => "markdown",
            Self::Memory => "memory",
            Self::PathHash => "pathhash",
        }
    }

    /// Reads a name, in any case.
    pub fn parse(name: &[u8]) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|t| name.eq_ignore_ascii_case(t.name().as_bytes()))
    }
}

/// What a key holds. A small collection is one allocation reached from here; what
/// would not fit in the size of a string is boxed, as every key pays for the
/// largest.
#[derive(Clone)]
pub enum Value {
    /// A string.
    Str(Str),
    /// A hash.
    Hash(Hash),
    /// A list.
    List(List),
    /// A set.
    Set(Set),
    /// A sorted set.
    ZSet(SortedSet),
    /// A stream. Unlike the collections, it stays when emptied.
    Stream(Box<Stream>),
    /// A Markdown document.
    Markdown(Box<crate::markdown::Document>),
    /// Agent memory.
    Memory(Box<crate::recall::Memory>),
    /// Paths, each with a hash.
    PathHash(Box<PathHash>),
}

const _: () = assert!(size_of::<Object>() == 32);

impl Value {
    /// Which type it is.
    pub fn kind(&self) -> Type {
        match self {
            Self::Str(_) => Type::String,
            Self::Hash(_) => Type::Hash,
            Self::List(_) => Type::List,
            Self::Set(_) => Type::Set,
            Self::ZSet(_) => Type::ZSet,
            Self::Stream(_) => Type::Stream,
            Self::Markdown(_) => Type::Markdown,
            Self::Memory(_) => Type::Memory,
            Self::PathHash(_) => Type::PathHash,
        }
    }

    /// Whether this is a collection with nothing left in it.
    pub fn is_empty_collection(&self) -> bool {
        match self {
            Self::Str(_) | Self::Stream(_) | Self::Markdown(_) => false,
            Self::Memory(m) => m.is_empty(),
            Self::PathHash(p) => p.is_empty(),
            Self::Hash(h) => h.is_empty(),
            Self::List(l) => l.is_empty(),
            Self::Set(s) => s.is_empty(),
            Self::ZSet(z) => z.is_empty(),
        }
    }
}

impl Value {
    /// The name Valkey gives the form closest to the one this is kept in, under
    /// a key this long.
    pub fn encoding(&self, key_len: usize) -> &'static str {
        let packed_or = |packed, other| if packed { "listpack" } else { other };

        match self {
            // Numbers are not kept as such: this tells what the text is.
            Self::Str(s) if integer(s).is_some() => "int",
            // As far as Valkey puts the key and value in one allocation.
            Self::Str(s) if key_len + s.len() <= 112 => "embstr",
            Self::Str(_) | Self::Markdown(_) | Self::Memory(_) => "raw",
            Self::Hash(h) => packed_or(matches!(h, Hash::Small(_)), "hashtable"),
            Self::List(l) => packed_or(l.is_packed(), "quicklist"),
            Self::Set(s) => s.encoding(),
            Self::ZSet(z) => packed_or(z.is_packed(), "skiplist"),
            Self::Stream(_) => "stream",
            Self::PathHash(_) => "pathhash",
        }
    }

    /// Whether moving it helps to free pages, and takes next to no time.
    pub fn is_worth_moving(&self) -> bool {
        const ITEMS: usize = 500;
        const BYTES: usize = 64 * 1024;
        const STRING: usize = 2048;

        let items = match self {
            // So few larger ones share a page that it empties by itself.
            Self::Str(s) => return s.heap_size() <= STRING,
            Self::Hash(h) => h.len(),
            Self::List(l) => l.len(),
            Self::Set(s) => s.len(),
            Self::ZSet(z) => z.len(),
            Self::Stream(s) => s.parts(),
            // It takes a copy to know their size.
            Self::Markdown(_) | Self::Memory(_) => return false,
            // Counting the fields takes a visit to each path.
            Self::PathHash(p) if p.len() > ITEMS => return false,
            Self::PathHash(p) => p.fields(),
        };
        items <= ITEMS && self.heap_size(Samples(0)) <= BYTES
    }

    /// Bytes it holds on the heap, beyond its own place in the key's entry.
    pub fn heap_size(&self, samples: Samples) -> usize {
        match self {
            Self::Str(s) => s.heap_size(),
            Self::Hash(h) => h.heap_size(samples),
            Self::List(l) => l.heap_size(samples),
            Self::Set(s) => s.heap_size(samples),
            Self::ZSet(z) => z.heap_size(samples),
            Self::Stream(s) => size_of::<Stream>() + s.heap_size(samples),
            Self::Markdown(d) => cloned_size(d),
            Self::Memory(m) => cloned_size(m),
            Self::PathHash(p) => size_of::<PathHash>() + p.heap_size(samples),
        }
    }
}

/// What a copy of `value` allocates, for those made of too many nested parts to
/// add up one by one.
fn cloned_size<T: Clone>(value: &T) -> usize {
    let before = crate::memory::used();
    let copy = value.clone();
    let size = crate::memory::used().saturating_sub(before);
    drop(copy);
    size_of::<T>() + size
}

impl Hash {
    /// Bytes it holds on the heap.
    pub fn heap_size(&self, samples: Samples) -> usize {
        match self {
            Self::Small(pack) => pack.heap_size(),
            Self::Full(hash) => {
                let expiries = hash.expiries.as_ref().map_or(0, |e| {
                    let times = e
                        .times
                        .keys()
                        .map(|field| size_of::<(Bytes, u64)>() + field.capacity());
                    size_of::<FieldExpiries>() + samples.total(e.times.len(), times)
                });
                size_of::<FullHash>() + hash.fields.heap_size(samples, Field::heap_size) + expiries
            }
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

/// The number of a numbered database, always under `DbIndex::COUNT`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DbIndex(u8);

impl DbIndex {
    /// Database 0, which a connection starts in.
    pub const FIRST: Self = Self(0);
    /// How many there are, as Valkey has by default.
    pub const COUNT: usize = 16;

    /// The database numbered `n`, if there is one.
    pub fn new(n: i64) -> Option<Self> {
        let n = u8::try_from(n).ok()?;
        (usize::from(n) < Self::COUNT).then_some(Self(n))
    }

    /// Reads it from an argument.
    pub fn parse(text: &[u8]) -> Option<Self> {
        integer(text).and_then(Self::new)
    }

    /// Every database, in order.
    pub fn all() -> impl Iterator<Item = Self> {
        (0..Self::COUNT as u8).map(Self)
    }

    /// The one after this, if it is not the last.
    pub fn next(self) -> Option<Self> {
        Self::new(i64::from(self.0) + 1)
    }

    /// Its number.
    pub fn get(self) -> u8 {
        self.0
    }
}

impl std::fmt::Display for DbIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Some of the numbered databases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbSet(u16);

// One bit for each.
const _: () = assert!(DbIndex::COUNT == u16::BITS as usize);

impl DbSet {
    /// None of them.
    pub const NONE: Self = Self(0);
    /// Every one.
    pub const ALL: Self = Self(u16::MAX);

    /// Whether `db` is one of these.
    pub fn holds(self, db: DbIndex) -> bool {
        self.0 & (1 << db.0) != 0
    }

    /// These, and `db`.
    #[must_use]
    pub fn with(self, db: DbIndex) -> Self {
        Self(self.0 | 1 << db.0)
    }

    /// Those that are not in `other`.
    #[must_use]
    pub fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    /// Each of them, in order.
    pub fn iter(self) -> impl Iterator<Item = DbIndex> {
        DbIndex::all().filter(move |&db| self.holds(db))
    }
}

impl FromIterator<DbIndex> for DbSet {
    fn from_iter<I: IntoIterator<Item = DbIndex>>(dbs: I) -> Self {
        dbs.into_iter().fold(Self::NONE, Self::with)
    }
}

/// What a cycle of removing what has expired came to.
#[derive(Debug, PartialEq)]
pub struct Swept<T> {
    /// What was removed.
    pub removed: Vec<T>,
    /// Whether it stopped for lack of time, with likely much left.
    pub more: bool,
}

/// All the databases.
// Boxed to keep what holds it small: most servers use one of them.
pub struct Databases(Box<[Db; DbIndex::COUNT]>);

impl Default for Databases {
    fn default() -> Self {
        Self(Box::new(std::array::from_fn(|_| Db::new())))
    }
}

impl std::ops::Index<DbIndex> for Databases {
    type Output = Db;

    fn index(&self, at: DbIndex) -> &Db {
        &self.0[usize::from(at.0)]
    }
}

impl std::ops::IndexMut<DbIndex> for Databases {
    fn index_mut(&mut self, at: DbIndex) -> &mut Db {
        &mut self.0[usize::from(at.0)]
    }
}

impl Databases {
    /// Each database with its number.
    pub fn iter(&self) -> impl Iterator<Item = (DbIndex, &Db)> {
        DbIndex::all().zip(self.0.iter())
    }

    /// Whether no database has a key.
    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|db| db.dict.is_empty())
    }

    /// Exchanges the data of two databases.
    pub fn swap(&mut self, a: DbIndex, b: DbIndex) {
        self.0.swap(usize::from(a.0), usize::from(b.0));
    }

    /// Deletes every key of every database.
    pub fn clear(&mut self) {
        self.0.iter_mut().for_each(Db::clear);
    }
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
    /// Whether what runs now does not count as a use of the keys.
    pub unseen: bool,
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
        // How often a key is used is not forgotten when it is written again.
        self.dict
            .insert_over(key, Object { value, access }, |new, old| {
                new.access = old.access;
                new.access.touch(now, rng);
            });
    }

    /// Deletes every key.
    pub fn clear(&mut self) {
        let (expired, lookups, due) = (self.expired, self.lookups, self.due);
        *self = Self::default();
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
