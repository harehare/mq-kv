//! What a key holds: the types of value, and what each needs of its own.

use crate::collections::{Set, SortedSet, Table, View};
use crate::db::Bytes;
use crate::entry::{Trail, Trailing};
use crate::eviction::Access;
use crate::footprint::Samples;
use crate::intset::integer;
use crate::list::List;
use crate::memory;
use crate::pack::Pack;
use crate::pathhash::PathHash;
use crate::stream::Stream;
use crate::text::Str;
use crate::time::UnixMillis;
use std::collections::HashMap;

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
    fields: Table<Trailing>,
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
    fn view(&self) -> View<'_, Trailing> {
        match self {
            Self::Small(pack) => View::Small(pack),
            Self::Full(full) => match &full.fields {
                Table::Small(pack) => View::Small(pack),
                Table::Large(dict) => View::Large(dict),
            },
        }
    }

    /// Changes the fields, moving to the full form if they outgrow a pack.
    fn change<T>(&mut self, change: impl FnOnce(&mut Table<Trailing>) -> T) -> T {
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
            Self::Stream(s) => memory::taken(size_of::<Stream>()) + s.heap_size(samples),
            Self::Markdown(d) => cloned_size(d) + d.shared_size(),
            Self::Memory(m) => cloned_size(m),
            Self::PathHash(p) => memory::taken(size_of::<PathHash>()) + p.heap_size(samples),
        }
    }
}

/// What a copy of `value` allocates, for those made of too many nested parts to
/// add up one by one.
fn cloned_size<T: Clone>(value: &T) -> usize {
    let before = memory::used();
    let copy = value.clone();
    let size = memory::used().saturating_sub(before);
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
                    memory::taken(size_of::<FieldExpiries>()) + samples.total(e.times.len(), times)
                });
                memory::taken(size_of::<FullHash>()) + hash.fields.heap_size(samples) + expiries
            }
        }
    }
}

impl Trail for Object {}
impl Trail for Score {}

/// A value and what eviction needs to know about it.
pub struct Object {
    /// The value itself.
    pub value: Value,
    /// Use of the key, for eviction.
    pub access: Access,
}
