//! What hashes, sets and sorted sets keep their entries in. A small one is a
//! `Pack` that is searched from the start and scanned in one reply; a large one
//! is a hash table that can be scanned a part at a time.

use std::collections::BTreeSet;
use std::ops::Bound;

use crate::db::{Bytes, End, Score};
use crate::dict::Dict;
use crate::pack::Pack;

/// The most entries that are packed together.
pub const SMALL: usize = 128;
/// The longest name or value that is packed with others.
const SHORT: usize = 64;

/// What a hash table keeps for a name. `Box<[u8]>` is 8 bytes less than `Vec`,
/// as it has no spare room.
pub type Name = Box<[u8]>;

/// What a `Table` has beside each name.
pub trait Cell {
    /// Whether there is anything, or only names.
    const HELD: bool;

    /// Makes one of its bytes.
    fn of(bytes: &[u8]) -> Self;
    /// Its bytes.
    fn bytes(&self) -> &[u8];
}

impl Cell for () {
    const HELD: bool = false;

    fn of(_: &[u8]) -> Self {}

    fn bytes(&self) -> &[u8] {
        &[]
    }
}

impl Cell for Name {
    const HELD: bool = true;

    fn of(bytes: &[u8]) -> Self {
        bytes.into()
    }

    fn bytes(&self) -> &[u8] {
        self
    }
}

/// Visits about `count` entries of `dict` from `cursor` and returns the next
/// cursor, 0 when done.
fn scan_dict<V>(
    dict: &Dict<Name, V>,
    mut cursor: u64,
    count: usize,
    mut visit: impl FnMut(&[u8], &V),
) -> u64 {
    let mut seen = 0;

    // Bounds the work on a sparse table.
    for _ in 0..count.saturating_mul(10) {
        cursor = dict.scan(cursor, |name, value| {
            seen += 1;
            visit(name, value);
        });

        if cursor == 0 || seen >= count {
            break;
        }
    }

    cursor
}

/// Names, each with a value if `V` holds one.
#[derive(Clone)]
pub enum Table<V> {
    /// Up to `SMALL` short entries, oldest first: `name` or `name value`.
    Small(Pack),
    /// Stays large even if it shrinks, so that a scan can go on.
    Large(Box<Dict<Name, V>>),
}

impl<V> Default for Table<V> {
    fn default() -> Self {
        Self::Small(Pack::default())
    }
}

/// The entries of a pack: position, name and value.
fn packed<V: Cell>(pack: &Pack) -> impl Iterator<Item = (usize, &[u8], &[u8])> {
    let mut entries = pack.entries();

    std::iter::from_fn(move || {
        let (at, name) = entries.next()?;
        let value = if V::HELD { entries.next()?.1 } else { &[] };
        Some((at, name, value))
    })
}

impl<V: Cell> Table<V> {
    /// Stores a value; true if `name` is new.
    pub fn insert(&mut self, name: &[u8], value: &[u8]) -> bool {
        let pack = match self {
            Self::Large(dict) => return dict.insert(name.into(), V::of(value)).is_none(),
            Self::Small(pack) => pack,
        };
        let at = packed::<V>(pack).find(|(_, n, _)| *n == name);
        let at = at.map(|(at, ..)| at);
        let full = pack.len() >= if V::HELD { SMALL * 2 } else { SMALL };
        let short = name.len() <= SHORT && value.len() <= SHORT;

        match at {
            Some(_) if !V::HELD => return false,
            Some(at) if short => {
                if let Some((value_at, _)) = pack.entries().starting(at).nth(1) {
                    pack.replace(value_at, value);
                }

                return false;
            }
            None if short && !full => {
                pack.push_back(name);

                if V::HELD {
                    pack.push_back(value);
                }

                return true;
            }
            _ => {}
        }

        let mut dict = Box::new(Dict::new());

        for (_, name, value) in packed::<V>(pack) {
            dict.insert(name.into(), V::of(value));
        }

        dict.insert(name.into(), V::of(value));
        *self = Self::Large(dict);
        at.is_none()
    }

    /// Removes `name`; false if it was not there.
    pub fn remove(&mut self, name: &[u8]) -> bool {
        match self {
            Self::Small(pack) => {
                let Some((at, ..)) = packed::<V>(pack).find(|(_, n, _)| *n == name) else {
                    return false;
                };

                if V::HELD
                    && let Some((value_at, _)) = pack.entries().starting(at).nth(1)
                {
                    pack.remove(value_at);
                }

                pack.remove(at);
                true
            }
            Self::Large(dict) => dict.remove(name).is_some(),
        }
    }

    /// The value of `name`.
    pub fn get(&self, name: &[u8]) -> Option<&[u8]> {
        match self {
            Self::Small(pack) => packed::<V>(pack)
                .find(|(_, n, _)| *n == name)
                .map(|(.., value)| value),
            Self::Large(dict) => dict.peek(name).map(V::bytes),
        }
    }

    /// Whether `name` is there.
    pub fn contains(&self, name: &[u8]) -> bool {
        self.get(name).is_some()
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        match self {
            Self::Small(pack) if V::HELD => pack.len() / 2,
            Self::Small(pack) => pack.len(),
            Self::Large(dict) => dict.len(),
        }
    }

    /// Whether there are no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Every entry once, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let (small, large) = match self {
            Self::Small(pack) => (Some(packed::<V>(pack)), None),
            Self::Large(dict) => (None, Some(dict.iter())),
        };
        let small = small.into_iter().flatten().map(|(_, n, v)| (n, v));
        let large = large.into_iter().flatten().map(|(n, v)| (&**n, v.bytes()));
        small.chain(large)
    }

    /// Visits about `count` entries from `cursor` and returns the next cursor,
    /// 0 when done. Every entry present for the whole scan is visited, some
    /// perhaps twice.
    pub fn scan(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], &[u8])) -> u64 {
        match self {
            Self::Small(pack) => {
                packed::<V>(pack).for_each(|(_, name, value)| visit(name, value));
                0
            }
            Self::Large(dict) => scan_dict(dict, cursor, count, |n, v| visit(n, v.bytes())),
        }
    }
}

/// Distinct byte strings.
#[derive(Clone, Default)]
pub struct Set(Table<()>);

impl Set {
    /// True if `member` is new.
    pub fn insert(&mut self, member: &[u8]) -> bool {
        self.0.insert(member, &[])
    }

    /// False if there was no such member.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        self.0.remove(member)
    }

    /// Whether `member` is there.
    pub fn contains(&self, member: &[u8]) -> bool {
        self.0.contains(member)
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no members.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every member once, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.0.iter().map(|(member, _)| member)
    }

    /// The table behind the set, for scanning.
    pub fn table(&self) -> &Table<()> {
        &self.0
    }
}

impl<'a> Extend<&'a [u8]> for Set {
    fn extend<I: IntoIterator<Item = &'a [u8]>>(&mut self, members: I) {
        for member in members {
            self.insert(member);
        }
    }
}

impl<'a> FromIterator<&'a [u8]> for Set {
    fn from_iter<I: IntoIterator<Item = &'a [u8]>>(members: I) -> Self {
        let mut set = Self::default();

        set.extend(members);
        set
    }
}

/// Members ordered by score, then by name.
#[derive(Clone)]
pub enum SortedSet {
    /// Up to `SMALL` short members in order: `member score`.
    Small(Pack),
    /// Stays large even if it shrinks.
    Large(Box<Ranked>),
}

/// A large sorted set: one table to find a member, one to go in order.
#[derive(Clone, Default)]
pub struct Ranked {
    scores: Dict<Name, Score>,
    order: BTreeSet<(Score, Name)>,
}

impl Ranked {
    fn insert(&mut self, member: &[u8], score: Score) -> bool {
        let old = self.scores.insert(member.into(), score);
        let mut entry = (score, Name::from(member));

        if old == Some(score) {
            return false;
        }

        if let Some(old) = old {
            entry.0 = old;
            self.order.remove(&entry);
            entry.0 = score;
        }

        self.order.insert(entry);
        old.is_none()
    }

    fn remove(&mut self, member: &[u8]) -> bool {
        match self.scores.remove(member) {
            Some(score) => self.order.remove(&(score, member.into())),
            None => false,
        }
    }
}

/// The bytes a score is packed as: a small whole number takes less.
fn pack_score(score: f64) -> ([u8; 8], usize) {
    let mut out = [0; 8];
    let whole = score as i32;

    if f64::from(whole) != score {
        return (score.to_le_bytes(), 8);
    }

    let len = match whole {
        -0x80..=0x7f => 1,
        -0x8000..=0x7fff => 2,
        _ => 4,
    };
    // The lowest bytes come first, and those left out only repeat the sign.
    out[..4].copy_from_slice(&whole.to_le_bytes());
    (out, len)
}

fn unpack_score(bytes: &[u8]) -> f64 {
    match *bytes {
        [a] => f64::from(i8::from_le_bytes([a])),
        [a, b] => f64::from(i16::from_le_bytes([a, b])),
        [a, b, c, d] => f64::from(i32::from_le_bytes([a, b, c, d])),
        [a, b, c, d, e, f, g, h] => f64::from_le_bytes([a, b, c, d, e, f, g, h]),
        _ => 0.0,
    }
}

impl Default for SortedSet {
    fn default() -> Self {
        Self::Small(Pack::default())
    }
}

/// Position, member and score of each entry of a packed sorted set.
fn scored(pack: &Pack) -> impl DoubleEndedIterator<Item = (usize, &[u8], f64)> {
    pack.pairs()
        .map(|(at, member, score)| (at, member, unpack_score(score)))
}

fn remove_pair(pack: &mut Pack, at: usize) {
    if let Some((score_at, _)) = pack.entries().starting(at).nth(1) {
        pack.remove(score_at);
        pack.remove(at);
    }
}

impl SortedSet {
    /// Returns `true` if `member` is new.
    pub fn insert(&mut self, member: &[u8], score: f64) -> bool {
        // -0.0 sorts apart from 0.0 under `total_cmp`.
        let score = Score(if score == 0.0 { 0.0 } else { score });
        let pack = match self {
            Self::Large(ranked) => return ranked.insert(member, score),
            Self::Small(pack) => pack,
        };
        let old = scored(pack).find(|&(_, m, _)| m == member);
        let old = old.map(|(at, ..)| at);

        if let Some(at) = old {
            remove_pair(pack, at);
        }

        if member.len() <= SHORT && pack.len() / 2 < SMALL {
            let (bytes, len) = pack_score(score.0);
            let after = scored(pack)
                .find(|&(_, m, s)| (Score(s), m) > (score, member))
                .map(|(at, ..)| at);

            match after {
                // The score first, as the member then goes in before it.
                Some(at) => {
                    let at = pack.insert(at, &bytes[..len]);
                    pack.insert(at, member);
                }
                None => {
                    pack.push_back(member);
                    pack.push_back(&bytes[..len]);
                }
            }

            return old.is_none();
        }

        let mut ranked = Box::<Ranked>::default();

        for (_, member, score) in scored(pack) {
            ranked.insert(member, Score(score));
        }

        ranked.insert(member, score);
        *self = Self::Large(ranked);
        old.is_none()
    }

    /// Removes a member; false if there was none.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self {
            Self::Small(pack) => {
                let found = scored(pack).find(|&(_, m, _)| m == member);
                let Some((at, ..)) = found else {
                    return false;
                };
                remove_pair(pack, at);
                true
            }
            Self::Large(ranked) => ranked.remove(member),
        }
    }

    /// The score of a member.
    pub fn score(&self, member: &[u8]) -> Option<f64> {
        match self {
            Self::Small(pack) => scored(pack)
                .find(|&(_, m, _)| m == member)
                .map(|(.., score)| score),
            Self::Large(ranked) => ranked.scores.peek(member).map(|s| s.0),
        }
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        match self {
            Self::Small(pack) => pack.len() / 2,
            Self::Large(ranked) => ranked.scores.len(),
        }
    }

    /// Whether there are no members.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Like `Table::scan`.
    pub fn scan(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], f64)) -> u64 {
        match self {
            Self::Small(pack) => {
                scored(pack).for_each(|(_, member, score)| visit(member, score));
                0
            }
            Self::Large(ranked) => {
                scan_dict(&ranked.scores, cursor, count, |m, score| visit(m, score.0))
            }
        }
    }

    /// Members from the lowest score to the highest.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&[u8], f64)> {
        let (small, large) = match self {
            Self::Small(pack) => (Some(scored(pack)), None),
            Self::Large(ranked) => (None, Some(ranked.order.iter())),
        };
        let small = small.into_iter().flatten().map(|(_, m, s)| (m, s));
        small.chain(large.into_iter().flatten().map(|(s, m)| (&**m, s.0)))
    }

    /// Members between two scores, lowest first.
    pub fn by_score(&self, min: Bound<f64>, max: Bound<f64>) -> impl Iterator<Item = (&[u8], f64)> {
        let (from, above) = match min {
            Bound::Included(v) => (v, false),
            Bound::Excluded(v) => (v, true),
            Bound::Unbounded => (f64::NEG_INFINITY, false),
        };

        // -0.0 is stored as 0.0.
        let from = if from == 0.0 { 0.0 } else { from };
        let (small, large) = match self {
            Self::Small(pack) => (Some(scored(pack)), None),
            Self::Large(ranked) => {
                let first = (Score(from), Name::default());
                (None, Some(ranked.order.range(first..)))
            }
        };
        let small = small.into_iter().flatten().map(|(_, m, s)| (m, s));
        let large = large.into_iter().flatten().map(|(s, m)| (&**m, s.0));

        small
            .chain(large)
            .skip_while(move |&(_, s)| s < from || (above && s <= from))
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
                End::Lowest => self.iter().next(),
                End::Highest => self.iter().next_back(),
            };

            let Some((member, score)) = next.map(|(m, s)| (m.to_vec(), s)) else {
                break;
            };

            self.remove(&member);
            popped.push((member, score));
        }

        popped
    }
}
