//! Lists: items packed together, in several packs once there are many, after
//! Valkey's `quicklist`.

use crate::footprint::Samples;
use crate::memory;
use std::collections::VecDeque;

use crate::db::Bytes;
use crate::pack::Pack;

/// The most bytes in a pack of more than one item. Adding to the middle of a
/// pack moves what follows, so this bounds that work.
const FULL: usize = 4096;

/// Byte strings in order, quick to change at both ends.
#[derive(Clone)]
pub enum List {
    /// Up to `FULL` bytes.
    Small(Pack),
    /// Stays large even if it shrinks.
    Large(Box<Packs>),
}

/// The packs of a large list. None is empty.
#[derive(Clone)]
pub struct Packs {
    packs: VecDeque<Pack>,
    len: usize,
}

/// An end of a list.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Side {
    /// The head.
    Left,
    /// The tail.
    Right,
}

impl Default for List {
    fn default() -> Self {
        Self::Small(Pack::default())
    }
}

fn push(pack: &mut Pack, side: Side, item: &[u8]) {
    match side {
        Side::Left => pack.push_front(item),
        Side::Right => pack.push_back(item),
    }
}

fn pop(pack: &mut Pack, side: Side) -> Option<Bytes> {
    let (at, item) = match side {
        Side::Left => pack.entries().next(),
        Side::Right => pack.entries().next_back(),
    }?;
    let item = item.to_vec();
    pack.remove(at);
    Some(item)
}

impl Packs {
    fn push(&mut self, side: Side, item: &[u8]) {
        let end = match side {
            Side::Left => self.packs.front_mut(),
            Side::Right => self.packs.back_mut(),
        };
        self.len += 1;

        if let Some(pack) = end.filter(|pack| pack.has_room(item, FULL)) {
            return push(pack, side, item);
        }

        let pack = Pack::from_iter([item]);

        match side {
            Side::Left => self.packs.push_front(pack),
            Side::Right => self.packs.push_back(pack),
        }
    }

    fn pop(&mut self, side: Side) -> Option<Bytes> {
        let end = match side {
            Side::Left => self.packs.front_mut(),
            Side::Right => self.packs.back_mut(),
        }?;
        let item = pop(end, side);

        if end.is_empty() {
            match side {
                Side::Left => self.packs.pop_front(),
                Side::Right => self.packs.pop_back(),
            };
        }

        self.len -= 1;
        item
    }

    /// The pack that holds the item with this index, and the index within it.
    fn locate(&self, mut index: usize) -> Option<(usize, usize)> {
        for (i, pack) in self.packs.iter().enumerate() {
            match index.checked_sub(pack.len()) {
                Some(rest) => index = rest,
                None => return Some((i, index)),
            }
        }

        None
    }

    /// Divides a pack that has grown too big.
    fn split_if_full(&mut self, i: usize) {
        let pack = &mut self.packs[i];

        if pack.size() > FULL && pack.len() > 1 {
            let half = pack.split_half();
            self.packs.insert(i + 1, half);
        }
    }
}

impl List {
    /// Whether it is a single pack.
    pub fn is_packed(&self) -> bool {
        matches!(self, Self::Small(_))
    }

    /// Bytes it holds on the heap.
    pub fn heap_size(&self, samples: Samples) -> usize {
        match self {
            Self::Small(pack) => pack.heap_size(),
            Self::Large(list) => {
                let packs = list.packs.iter().map(Pack::heap_size);
                memory::taken(size_of::<Packs>())
                    + memory::taken(list.packs.capacity() * size_of::<Pack>())
                    + samples.total(list.packs.len(), packs)
            }
        }
    }

    /// Number of items.
    pub fn len(&self) -> usize {
        match self {
            Self::Small(pack) => pack.len(),
            Self::Large(large) => large.len,
        }
    }

    /// Whether there are no items.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn grow(&mut self) -> &mut Packs {
        if let Self::Small(pack) = self {
            let pack = std::mem::take(pack);
            let len = pack.len();
            let packs = if len == 0 { None } else { Some(pack) };
            *self = Self::Large(Box::new(Packs {
                packs: packs.into_iter().collect(),
                len,
            }));
        }

        match self {
            Self::Large(large) => large,
            Self::Small(_) => unreachable!("it was just made large"),
        }
    }

    /// Adds an item at an end.
    pub fn push(&mut self, side: Side, item: &[u8]) {
        match self {
            Self::Small(pack) if pack.has_room(item, FULL) => push(pack, side, item),
            _ => self.grow().push(side, item),
        }
    }

    /// Takes the item at an end.
    pub fn pop(&mut self, side: Side) -> Option<Bytes> {
        match self {
            Self::Small(pack) => pop(pack, side),
            Self::Large(large) => large.pop(side),
        }
    }

    /// The item with this index.
    pub fn get(&self, index: usize) -> Option<&[u8]> {
        self.range(index, 1).next()
    }

    /// Replaces the item with this index; false if there is none.
    pub fn set(&mut self, index: usize, item: &[u8]) -> bool {
        if index >= self.len() {
            return false;
        }

        if let Self::Small(pack) = self
            && pack.has_room(item, FULL)
        {
            if let Some((at, _)) = pack.nth(index) {
                pack.replace(at, item);
            }

            return true;
        }

        let large = self.grow();

        if let Some((i, index)) = large.locate(index)
            && let Some((at, _)) = large.packs[i].nth(index)
        {
            large.packs[i].replace(at, item);
            large.split_if_full(i);
        }

        true
    }

    /// Adds an item so that it gets this index, at most the length.
    pub fn insert(&mut self, index: usize, item: &[u8]) {
        if index >= self.len() {
            return self.push(Side::Right, item);
        }

        if let Self::Small(pack) = self
            && pack.has_room(item, FULL)
        {
            if let Some((at, _)) = pack.nth(index) {
                pack.insert(at, item);
            }

            return;
        }

        let large = self.grow();

        if let Some((i, index)) = large.locate(index)
            && let Some((at, _)) = large.packs[i].nth(index)
        {
            large.packs[i].insert(at, item);
            large.len += 1;
            large.split_if_full(i);
        }
    }

    /// Keeps `take` items after the first `skip`.
    pub fn trim(&mut self, skip: usize, take: usize) {
        let after = self.len().saturating_sub(skip.saturating_add(take));

        for (side, mut count) in [(Side::Right, after), (Side::Left, skip)] {
            // Whole packs first, without looking into them.
            while let Self::Large(large) = self {
                let end = match side {
                    Side::Left => large.packs.front(),
                    Side::Right => large.packs.back(),
                };
                let Some(held) = end.map(Pack::len).filter(|&held| held <= count) else {
                    break;
                };

                match side {
                    Side::Left => large.packs.pop_front(),
                    Side::Right => large.packs.pop_back(),
                };
                large.len -= held;
                count -= held;
            }

            for _ in 0..count {
                self.pop(side);
            }
        }
    }

    fn packs(&self) -> impl DoubleEndedIterator<Item = &Pack> {
        let (small, large) = match self {
            Self::Small(pack) => (Some(pack), None),
            Self::Large(large) => (None, Some(large.packs.iter())),
        };
        small.into_iter().chain(large.into_iter().flatten())
    }

    /// The items from the head to the tail.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &[u8]> {
        self.packs().flat_map(Pack::iter)
    }

    /// `take` items after the first `skip`, passing whole packs over.
    pub fn range(&self, mut skip: usize, take: usize) -> impl Iterator<Item = &[u8]> {
        let mut packs = self.packs().peekable();

        while let Some(pack) = packs.next_if(|pack| pack.len() <= skip) {
            skip -= pack.len();
        }

        // The rest of the first pack, from its nearer end, then the others.
        let first = packs.next().and_then(|pack| {
            let (at, _) = pack.nth(skip)?;
            Some(pack.entries().starting(at).map(|(_, item)| item))
        });

        first
            .into_iter()
            .flatten()
            .chain(packs.flat_map(Pack::iter))
            .take(take)
    }
}

impl<'a> FromIterator<&'a [u8]> for List {
    fn from_iter<I: IntoIterator<Item = &'a [u8]>>(items: I) -> Self {
        let mut list = Self::default();
        items
            .into_iter()
            .for_each(|item| list.push(Side::Right, item));
        list
    }
}
