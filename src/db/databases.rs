//! The numbered databases, of which a client is in one at a time.

use crate::db::{Db, Freeing};
use crate::intset::integer;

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
    pub fn clear(&mut self, freeing: Freeing) {
        self.0.iter_mut().for_each(|db| db.clear(freeing));
    }
}
