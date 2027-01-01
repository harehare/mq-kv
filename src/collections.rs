//! What hashes, sets and sorted sets keep their entries in. A small one is a
//! `Pack` that is searched from the start and scanned in one reply; a large one
//! is a hash table that can be scanned a part at a time.

use crate::footprint::Samples;
use crate::intset::{Digits, IntSet, integer};
use crate::memory;
use std::ops::{Bound, Deref};

use crate::db::{Bytes, End, Score};
use crate::dict::Dict;
use crate::entry::{Entry, Trail, Trailing};
use crate::pack::Pack;
use crate::ranked::Ranked;

/// The most entries that are packed together.
pub const SMALL: usize = 128;
/// The longest name or value that is packed with others.
const SHORT: usize = 64;

/// What a `Table` has beside each name.
pub trait Cell: Trail + Sized {
    /// Whether there is anything, or only names.
    const HELD: bool;

    /// The bytes of the value of `entry`.
    fn value(entry: &Entry<Self>) -> &[u8];
    /// Stores `value` for `name` in `dict`; true if the name is new.
    fn store(dict: &mut Dict<Self>, name: &[u8], value: &[u8]) -> bool;
}

impl Cell for () {
    const HELD: bool = false;

    fn value(_: &Entry<Self>) -> &[u8] {
        &[]
    }

    fn store(dict: &mut Dict<Self>, name: &[u8], _: &[u8]) -> bool {
        dict.insert(name, ()).is_none()
    }
}

impl Cell for Trailing {
    const HELD: bool = true;

    fn value(entry: &Entry<Self>) -> &[u8] {
        entry.bytes()
    }

    fn store(dict: &mut Dict<Self>, name: &[u8], value: &[u8]) -> bool {
        dict.set_bytes(name, value)
    }
}

/// Visits about `count` entries of `dict` from `cursor` and returns the next
/// cursor, 0 when done.
fn scan_dict<V: Trail>(
    dict: &Dict<V>,
    mut cursor: u64,
    count: usize,
    mut visit: impl FnMut(&Entry<V>),
) -> u64 {
    let mut seen = 0;

    // Bounds the work on a sparse table.
    for _ in 0..count.saturating_mul(10) {
        cursor = dict.scan_entries(cursor, |entry| {
            seen += 1;
            visit(entry);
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
    Large(Box<Dict<V>>),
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

/// A table to read, wherever its two forms are kept.
pub(crate) enum View<'a, V> {
    Small(&'a Pack),
    Large(&'a Dict<V>),
}

impl<'a, V: Cell> View<'a, V> {
    pub(crate) fn get(self, name: &[u8]) -> Option<&'a [u8]> {
        match self {
            Self::Small(pack) => packed::<V>(pack)
                .find(|(_, n, _)| *n == name)
                .map(|(.., value)| value),
            Self::Large(dict) => dict.entry(name).map(V::value),
        }
    }

    pub(crate) fn len(self) -> usize {
        match self {
            Self::Small(pack) if V::HELD => pack.len() / 2,
            Self::Small(pack) => pack.len(),
            Self::Large(dict) => dict.len(),
        }
    }

    pub(crate) fn random(self, random: u64) -> Option<(&'a [u8], &'a [u8])> {
        match self {
            Self::Small(pack) => {
                let held = if V::HELD { pack.len() / 2 } else { pack.len() };
                let at = random.checked_rem(held as u64)?;
                let (_, name, value) = packed::<V>(pack).nth(at as usize)?;
                Some((name, value))
            }
            Self::Large(dict) => {
                let entry = dict.fair_random_entry(random)?;
                Some((entry.name(), V::value(entry)))
            }
        }
    }

    pub(crate) fn iter(self) -> impl Iterator<Item = (&'a [u8], &'a [u8])> {
        let (small, large) = match self {
            Self::Small(pack) => (Some(packed::<V>(pack)), None),
            Self::Large(dict) => (None, Some(dict.entries())),
        };
        let small = small.into_iter().flatten().map(|(_, n, v)| (n, v));
        let large = large.into_iter().flatten();
        let large = large.map(|entry| (entry.name(), V::value(entry)));
        small.chain(large)
    }

    pub(crate) fn scan(
        self,
        cursor: u64,
        count: usize,
        mut visit: impl FnMut(&[u8], &[u8]),
    ) -> u64 {
        match self {
            Self::Small(pack) => {
                packed::<V>(pack).for_each(|(_, name, value)| visit(name, value));
                0
            }
            Self::Large(dict) => scan_dict(dict, cursor, count, |e| visit(e.name(), V::value(e))),
        }
    }
}

impl<V: Cell> Table<V> {
    /// Whether the entries are packed, not in a hash table.
    pub fn is_packed(&self) -> bool {
        matches!(self, Self::Small(_))
    }

    /// Bytes it holds on the heap.
    pub fn heap_size(&self, samples: Samples) -> usize {
        match self {
            Self::Small(pack) => pack.heap_size(),
            Self::Large(dict) => {
                memory::taken(size_of::<Dict<V>>()) + dict.heap_size(samples, |_| 0)
            }
        }
    }

    /// Stores a value; true if `name` is new.
    pub fn insert(&mut self, name: &[u8], value: &[u8]) -> bool {
        let pack = match self {
            Self::Large(dict) => return V::store(dict, name, value),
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
            V::store(&mut dict, name, value);
        }

        V::store(&mut dict, name, value);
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

    fn view(&self) -> View<'_, V> {
        match self {
            Self::Small(pack) => View::Small(pack),
            Self::Large(dict) => View::Large(dict),
        }
    }

    /// The value of `name`.
    pub fn get(&self, name: &[u8]) -> Option<&[u8]> {
        self.view().get(name)
    }

    /// Whether `name` is there.
    pub fn contains(&self, name: &[u8]) -> bool {
        self.get(name).is_some()
    }

    /// Number of entries.
    pub fn len(&self) -> usize {
        self.view().len()
    }

    /// Whether there are no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Every entry once, in no particular order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.view().iter()
    }

    /// Some entry, picked by `random`.
    pub fn random(&self, random: u64) -> Option<(&[u8], &[u8])> {
        self.view().random(random)
    }

    /// Visits about `count` entries from `cursor` and returns the next cursor,
    /// 0 when done. Every entry present for the whole scan is visited, some
    /// perhaps twice.
    pub fn scan(&self, cursor: u64, count: usize, visit: impl FnMut(&[u8], &[u8])) -> u64 {
        self.view().scan(cursor, count, visit)
    }
}

/// The most members of a set that are kept as integers.
pub const MOST_INTEGERS: usize = 512;

/// A member of a set, which of an integer is spelled when it is read.
#[derive(Clone, Copy)]
pub enum Member<'a> {
    /// One kept as it is.
    Bytes(&'a [u8]),
    /// One of a set of integers.
    Integer(Digits),
}

impl Deref for Member<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Bytes(bytes) => bytes,
            Self::Integer(digits) => digits.as_bytes(),
        }
    }
}

impl AsRef<[u8]> for Member<'_> {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

/// Distinct byte strings.
#[derive(Clone)]
pub enum Set {
    /// Up to `MOST_INTEGERS` members that are all integers.
    Integers(IntSet),
    /// Does not go back to integers. Boxed, to keep a `Set` small.
    Strings(Box<Table<()>>),
}

impl Default for Set {
    fn default() -> Self {
        Self::Integers(IntSet::default())
    }
}

impl Set {
    /// What `OBJECT ENCODING` calls the way it is kept.
    pub fn encoding(&self) -> &'static str {
        match self {
            Self::Integers(_) => "intset",
            Self::Strings(table) if table.is_packed() => "listpack",
            Self::Strings(_) => "hashtable",
        }
    }

    /// Bytes it holds on the heap.
    pub fn heap_size(&self, samples: Samples) -> usize {
        match self {
            Self::Integers(set) => set.heap_size(),
            Self::Strings(table) => {
                memory::taken(size_of::<Table<()>>()) + table.heap_size(samples)
            }
        }
    }

    /// True if `member` is new.
    pub fn insert(&mut self, member: &[u8]) -> bool {
        let integers = match self {
            Self::Strings(table) => return table.insert(member, &[]),
            Self::Integers(integers) => integers,
        };

        if let Some(number) = integer(member)
            && (integers.len() < MOST_INTEGERS || integers.contains(number))
        {
            return integers.insert(number);
        }

        let mut table = Table::default();

        for number in integers.iter() {
            table.insert(Digits::of(number).as_bytes(), &[]);
        }

        let new = table.insert(member, &[]);
        *self = Self::Strings(Box::new(table));
        new
    }

    /// False if there was no such member.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        match self {
            Self::Integers(set) => integer(member).is_some_and(|n| set.remove(n)),
            Self::Strings(table) => table.remove(member),
        }
    }

    /// Whether `member` is there.
    pub fn contains(&self, member: &[u8]) -> bool {
        match self {
            Self::Integers(set) => integer(member).is_some_and(|n| set.contains(n)),
            Self::Strings(table) => table.contains(member),
        }
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        match self {
            Self::Integers(set) => set.len(),
            Self::Strings(table) => table.len(),
        }
    }

    /// Whether there are no members.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Every member once: integers in order, others in no particular one.
    pub fn iter(&self) -> impl Iterator<Item = Member<'_>> {
        let (integers, strings) = match self {
            Self::Integers(set) => (Some(set.iter()), None),
            Self::Strings(table) => (None, Some(table.iter())),
        };
        let integers = integers.into_iter().flatten();
        let strings = strings.into_iter().flatten();

        integers
            .map(|n| Member::Integer(Digits::of(n)))
            .chain(strings.map(|(member, _)| Member::Bytes(member)))
    }

    /// The integers, if that is how all of `sets` are kept.
    fn all_integers<'a>(sets: &[&'a Set]) -> Option<Vec<&'a IntSet>> {
        sets.iter()
            .map(|set| match set {
                Self::Integers(integers) => Some(integers),
                Self::Strings(_) => None,
            })
            .collect()
    }

    /// Some member, picked by `random`.
    pub fn random(&self, random: u64) -> Option<Member<'_>> {
        match self {
            Self::Integers(set) => {
                let at = random.checked_rem(set.len() as u64)?;
                set.get(at as usize).map(|n| Member::Integer(Digits::of(n)))
            }
            Self::Strings(table) => table.random(random).map(|(m, _)| Member::Bytes(m)),
        }
    }

    /// The members of `from` that are in all of `others`, or else in none of
    /// them.
    fn filtered<'a>(
        from: &'a Set,
        others: Vec<&'a Set>,
        in_all: bool,
    ) -> Box<dyn Iterator<Item = Member<'a>> + 'a> {
        // Numbers are compared as they are, and spelled only if kept.
        if let (Self::Integers(from), Some(others)) = (from, Self::all_integers(&others)) {
            let kept = from.iter().filter(move |&n| {
                if in_all {
                    others.iter().all(|set| set.contains(n))
                } else {
                    !others.iter().any(|set| set.contains(n))
                }
            });
            return Box::new(kept.map(|n| Member::Integer(Digits::of(n))));
        }

        Box::new(from.iter().filter(move |m| {
            if in_all {
                others.iter().all(|set| set.contains(m))
            } else {
                !others.iter().any(|set| set.contains(m))
            }
        }))
    }

    /// What is in any of `sets`.
    pub fn union(sets: &[&Set]) -> Set {
        if let Some(integers) = Self::all_integers(sets) {
            let mut all: Vec<i64> = integers.iter().flat_map(|set| set.iter()).collect();
            all.sort_unstable();
            all.dedup();

            if all.len() <= MOST_INTEGERS {
                return Self::Integers(IntSet::sorted(&all));
            }
        }

        let mut union = Self::default();
        sets.iter().for_each(|set| union.extend(set.iter()));
        union
    }

    /// What is in every one of `sets`. The smallest is walked, so that the time
    /// goes with its size.
    pub fn intersection(mut sets: Vec<&Set>) -> impl Iterator<Item = Member<'_>> {
        sets.sort_by_key(|set| set.len());
        let smallest = (!sets.is_empty()).then(|| sets.remove(0));
        smallest
            .into_iter()
            .flat_map(move |from| Self::filtered(from, sets.clone(), true))
    }

    /// What is in `from` and in none of `others`.
    pub fn difference<'a>(from: &'a Set, others: Vec<&'a Set>) -> impl Iterator<Item = Member<'a>> {
        Self::filtered(from, others, false)
    }

    /// As `Table::scan`. Integers are all visited at once.
    pub fn scan(&self, cursor: u64, count: usize, mut visit: impl FnMut(&[u8], &[u8])) -> u64 {
        match self {
            Self::Integers(set) => {
                set.iter()
                    .for_each(|n| visit(Digits::of(n).as_bytes(), &[]));
                0
            }
            Self::Strings(table) => table.scan(cursor, count, visit),
        }
    }
}

impl<M: AsRef<[u8]>> Extend<M> for Set {
    fn extend<I: IntoIterator<Item = M>>(&mut self, members: I) {
        for member in members {
            self.insert(member.as_ref());
        }
    }
}

impl<M: AsRef<[u8]>> FromIterator<M> for Set {
    fn from_iter<I: IntoIterator<Item = M>>(members: I) -> Self {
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

/// What a number of decimal places divides by. Each is exact as an `f64`.
const SCALES: [f64; 4] = [10.0, 100.0, 1_000.0, 10_000.0];
/// Bytes of a large whole number, such as a time in milliseconds.
const LONG: usize = 6;

/// A score as the bytes it is packed as. Their number tells what they are:
///
/// | Bytes | What |
/// | --- | --- |
/// | 1, 2, 4, 6 | A whole number |
/// | 3, 5 | The decimal places, then the digits as a whole number of 2 or 4 bytes |
/// | 8 | The `f64` itself |
struct PackedScore {
    bytes: [u8; 8],
    len: usize,
}

impl PackedScore {
    /// The shortest form that gives back exactly `score`, which is not `-0.0`.
    fn new(score: f64) -> Self {
        Self::whole(score)
            .or_else(|| Self::fraction(score))
            .unwrap_or_else(|| Self {
                bytes: score.to_le_bytes(),
                len: 8,
            })
    }

    fn whole(score: f64) -> Option<Self> {
        let whole = score as i64;
        let exact = whole as f64 == score && (-(1 << 47)..1 << 47).contains(&whole);
        let len = match whole {
            -0x80..=0x7f => 1,
            -0x8000..=0x7fff => 2,
            -0x8000_0000..=0x7fff_ffff => 4,
            _ => LONG,
        };
        // The lowest bytes come first, and those left out only repeat the sign.
        exact.then(|| Self {
            bytes: whole.to_le_bytes(),
            len,
        })
    }

    fn fraction(score: f64) -> Option<Self> {
        (1..).zip(SCALES).find_map(|(places, scale)| {
            // Out of range saturates, and then does not give the score back.
            let digits = (score * scale).round() as i32;

            if f64::from(digits) / scale != score {
                return None;
            }

            let mut bytes = [places, 0, 0, 0, 0, 0, 0, 0];
            bytes[1..5].copy_from_slice(&digits.to_le_bytes());
            let len = if i16::try_from(digits).is_ok() { 3 } else { 5 };
            Some(Self { bytes, len })
        })
    }

    fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

fn unpack_score(bytes: &[u8]) -> f64 {
    let fraction = |places: u8, digits: i32| {
        let scale = SCALES.get(usize::from(places).wrapping_sub(1));
        scale.map_or(0.0, |scale| f64::from(digits) / scale)
    };

    match *bytes {
        [a] => f64::from(i8::from_le_bytes([a])),
        [a, b] => f64::from(i16::from_le_bytes([a, b])),
        [places, a, b] => fraction(places, i16::from_le_bytes([a, b]).into()),
        [a, b, c, d] => f64::from(i32::from_le_bytes([a, b, c, d])),
        [places, a, b, c, d] => fraction(places, i32::from_le_bytes([a, b, c, d])),
        [a, b, c, d, e, f] => {
            let low = u32::from_le_bytes([a, b, c, d]);
            let high = i16::from_le_bytes([e, f]);
            (i64::from(high) << 32 | i64::from(low)) as f64
        }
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
    /// Whether the members are packed, not ranked.
    pub fn is_packed(&self) -> bool {
        matches!(self, Self::Small(_))
    }

    /// Bytes it holds on the heap.
    pub fn heap_size(&self, samples: Samples) -> usize {
        match self {
            Self::Small(pack) => pack.heap_size(),
            Self::Large(ranked) => memory::taken(size_of::<Ranked>()) + ranked.heap_size(samples),
        }
    }

    /// Returns `true` if `member` is new.
    pub fn insert(&mut self, member: &[u8], score: f64) -> bool {
        // -0.0 sorts apart from 0.0 under `total_cmp`.
        let score = Score(if score == 0.0 { 0.0 } else { score });
        let pack = match self {
            Self::Large(ranked) => return ranked.insert(member, score),
            Self::Small(pack) => pack,
        };
        // Only the member is looked at, so that no score is unpacked for it.
        let old = pack.pairs().find(|&(_, m, _)| m == member);
        let old = old.map(|(at, ..)| at);

        if let Some(at) = old {
            remove_pair(pack, at);
        }

        if member.len() <= SHORT && pack.len() / 2 < SMALL {
            let packed = PackedScore::new(score.0);
            let after = scored(pack)
                .find(|&(_, m, s)| (Score(s), m) > (score, member))
                .map(|(at, ..)| at);

            match after {
                // The score first, as the member then goes in before it.
                Some(at) => {
                    let at = pack.insert(at, packed.as_bytes());
                    pack.insert(at, member);
                }
                None => {
                    pack.push_back(member);
                    pack.push_back(packed.as_bytes());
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
            Self::Large(ranked) => ranked.score(member).map(|s| s.0),
        }
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        match self {
            Self::Small(pack) => pack.len() / 2,
            Self::Large(ranked) => ranked.len(),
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
            Self::Large(ranked) => scan_dict(ranked.members(), cursor, count, |entry| {
                visit(entry.name(), entry.value().0)
            }),
        }
    }

    /// Number of members before this one.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        match self {
            Self::Small(pack) => scored(pack).position(|(_, m, _)| m == member),
            Self::Large(ranked) => ranked.rank(member),
        }
    }

    /// Members from the lowest score to the highest.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&[u8], f64)> {
        self.range(0, self.len())
    }

    /// Some member, picked by `random`.
    pub fn random(&self, random: u64) -> Option<(&[u8], f64)> {
        let at = random.checked_rem(self.len() as u64)?;
        self.range(at as usize, 1).next()
    }

    /// `take` members after the first `skip`, lowest score first.
    pub fn range(&self, skip: usize, take: usize) -> impl DoubleEndedIterator<Item = (&[u8], f64)> {
        let (small, large) = match self {
            Self::Small(pack) => {
                let mut pairs = pack.pairs();

                // From both ends, as what is left has to be read backwards too.
                for _ in 0..skip {
                    pairs.next();
                }

                for _ in skip.saturating_add(take)..self.len() {
                    pairs.next_back();
                }

                (Some(pairs), None)
            }
            Self::Large(ranked) => (None, Some(ranked.range(skip, take))),
        };
        let small = small.into_iter().flatten();
        let small = small.map(|(_, member, score)| (member, unpack_score(score)));
        small.chain(large.into_iter().flatten().map(|(m, s)| (m, s.0)))
    }

    /// Where the members between two scores are: how many come before them, and
    /// how many there are.
    pub fn between(&self, min: Bound<f64>, max: Bound<f64>) -> (usize, usize) {
        let count_while = |before: &dyn Fn(f64) -> bool| match self {
            Self::Small(pack) => scored(pack).take_while(|&(.., s)| before(s)).count(),
            Self::Large(ranked) => ranked.count_while(|s| before(s.0)),
        };
        let from = count_while(&|score| match min {
            Bound::Included(v) => score < v,
            Bound::Excluded(v) => score <= v,
            Bound::Unbounded => false,
        });
        let to = count_while(&|score| match max {
            Bound::Included(v) => score <= v,
            Bound::Excluded(v) => score < v,
            Bound::Unbounded => true,
        });
        (from, to.saturating_sub(from))
    }

    /// Members between two scores, lowest first.
    pub fn by_score(
        &self,
        min: Bound<f64>,
        max: Bound<f64>,
    ) -> impl DoubleEndedIterator<Item = (&[u8], f64)> {
        let (skip, take) = self.between(min, max);
        self.range(skip, take)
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

#[cfg(test)]
mod score_tests {
    use super::*;

    fn packed(score: f64) -> usize {
        let packed = PackedScore::new(score);
        let back = unpack_score(packed.as_bytes());
        assert_eq!(back.to_bits(), score.to_bits(), "{score}");
        packed.len
    }

    #[test]
    fn a_score_is_given_back_as_it_was() {
        let big = (1_u64 << 47) as f64;
        let cases = [
            (0.0, 1),
            (-128.0, 1),
            (128.0, 2),
            (32768.0, 4),
            (-2_147_483_648.0, 4),
            (2_147_483_648.0, 6),
            (1_800_000_000_000.0, 6),
            (-big, 6),
            (big - 1.0, 6),
            (big, 8),
            (0.5, 3),
            (-19.99, 3),
            (0.0001, 3),
            (1234.5678, 5),
            (0.00001, 8),
            (0.1 + 0.2, 8),
            (f64::MAX, 8),
            (f64::MIN_POSITIVE, 8),
            (f64::INFINITY, 8),
            (f64::NEG_INFINITY, 8),
        ];

        for (score, len) in cases {
            assert_eq!(packed(score), len, "{score}");
        }

        for digits in -100_000..100_000 {
            let digits = f64::from(digits);

            for scale in [1.0].iter().chain(&SCALES) {
                assert!(packed(digits / scale) <= 5);
            }
        }
    }
}
