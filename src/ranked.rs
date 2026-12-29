//! A large sorted set. Members are kept once, in a hash table; their order is
//! kept as pointers to them, in blocks that are counted, so that ranks are found
//! without passing over every member.

use crate::db::Score;
use crate::dict::Dict;
use crate::entry::Ref;
use crate::footprint::Samples;
use crate::memory;

/// The most members of a block. Adding one moves the pointers after it.
const FULL: usize = 256;

/// Members by name and by score.
///
/// Every pointer in `order` is to an entry of `members`, whose place in memory
/// never changes. A member leaves `order` before it is removed or its score is
/// changed: this is what makes following the pointers sound.
#[derive(Default)]
pub struct Ranked {
    members: Dict<Score>,
    order: Order,
}

/// Pointers in order of score, then name. No block is empty.
#[derive(Default)]
struct Order {
    blocks: Vec<Vec<Ref<Score>>>,
    /// The length of each block, close together so that adding them up is quick.
    counts: Vec<u16>,
}

/// Follows a pointer in `Order`.
fn follow<'a>(member: Ref<Score>) -> (Score, &'a [u8]) {
    // SAFETY: see `Ranked`. `Order` is private to it, and the public functions
    // tie what they return to a borrow of the whole.
    let (name, score) = unsafe { member.get() };
    (*score, name)
}

impl Order {
    /// The block where `before` turns false, and the index within it, given that
    /// it is true up to some member and false from there on.
    fn find(&self, before: impl Fn((Score, &[u8])) -> bool) -> (usize, usize) {
        let holds = |block: &Vec<Ref<Score>>| block.last().is_some_and(|&m| before(follow(m)));
        let block = self.blocks.partition_point(holds);
        let within = self
            .blocks
            .get(block)
            .map_or(0, |b| b.partition_point(|&m| before(follow(m))));
        (block, within)
    }

    /// Number of members before a place.
    fn rank(&self, (block, within): (usize, usize)) -> usize {
        let before = self.counts[..block].iter().map(|&n| usize::from(n));
        before.sum::<usize>() + within
    }

    fn insert(&mut self, member: Ref<Score>) {
        let new = follow(member);
        let (mut block, mut within) = self.find(|held| held < new);

        // After the last one, where the block before may have room.
        if block == self.blocks.len() {
            match self.blocks.last() {
                Some(last) if last.len() < FULL => {
                    block -= 1;
                    within = last.len();
                }
                _ => {
                    self.blocks.push(Vec::new());
                    self.counts.push(0);
                }
            }
        } else if self.blocks[block].len() == FULL {
            let half = self.blocks[block].split_off(FULL / 2);
            self.blocks[block].shrink_to_fit();
            self.counts[block] = (FULL / 2) as u16;
            self.counts.insert(block + 1, half.len() as u16);
            self.blocks.insert(block + 1, half);

            if within > FULL / 2 {
                block += 1;
                within -= FULL / 2;
            }
        }

        self.blocks[block].insert(within, member);
        self.counts[block] += 1;
    }

    fn remove(&mut self, member: (Score, &[u8])) {
        let (block, within) = self.find(|held| held < member);
        self.blocks[block].remove(within);
        self.counts[block] -= 1;

        // Joins two that fit in half of one, so that few are left near empty.
        let next = block + 1;
        let first = if next < self.blocks.len() {
            block
        } else {
            block.saturating_sub(1)
        };

        if self.blocks[block].is_empty() {
            self.blocks.remove(block);
            self.counts.remove(block);
        } else if first + 1 < self.blocks.len()
            && self.blocks[first].len() + self.blocks[first + 1].len() <= FULL / 2
        {
            let mut rest = self.blocks.remove(first + 1);
            self.counts[first] += self.counts.remove(first + 1);
            self.blocks[first].append(&mut rest);
        }
    }

    /// The block and the index within it of the member with this rank.
    fn place(&self, mut rank: usize) -> (usize, usize) {
        for (block, &count) in self.counts.iter().enumerate() {
            match rank.checked_sub(usize::from(count)) {
                Some(rest) => rank = rest,
                None => return (block, rank),
            }
        }

        (self.blocks.len(), 0)
    }
}

impl Ranked {
    /// Bytes it holds on the heap.
    pub fn heap_size(&self, samples: Samples) -> usize {
        let order = &self.order;
        let blocks = order.blocks.iter();
        let pointers: usize = blocks
            .map(|b| memory::taken(b.capacity() * size_of::<Ref<Score>>()))
            .sum();
        self.members.heap_size(samples, |_| 0)
            + memory::taken(order.blocks.capacity() * size_of::<Vec<Ref<Score>>>())
            + pointers
            + memory::taken(order.counts.capacity() * size_of::<u16>())
    }

    /// True if `member` is new.
    pub fn insert(&mut self, member: &[u8], score: Score) -> bool {
        let old = self.score(member);

        if old == Some(score) {
            return false;
        }

        if let Some(old) = old {
            self.order.remove((old, member));
        }

        self.members.insert(member, score);

        if let Some(entry) = self.members.entry(member) {
            self.order.insert(entry.into());
        }

        old.is_none()
    }

    /// False if there was no such member.
    pub fn remove(&mut self, member: &[u8]) -> bool {
        let Some(score) = self.score(member) else {
            return false;
        };

        self.order.remove((score, member));
        self.members.remove(member).is_some()
    }

    /// The score of a member.
    pub fn score(&self, member: &[u8]) -> Option<Score> {
        self.members.peek(member).copied()
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Whether there are no members.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// The members by name, for scanning.
    pub fn members(&self) -> &Dict<Score> {
        &self.members
    }

    /// Number of members before this one.
    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = self.score(member)?;
        Some(
            self.order
                .rank(self.order.find(|held| held < (score, member))),
        )
    }

    /// Number of members at the start whose score `before` accepts. It must
    /// accept all scores up to some point and none after.
    pub fn count_while(&self, before: impl Fn(Score) -> bool) -> usize {
        self.order.rank(self.order.find(|(score, _)| before(score)))
    }

    /// `take` members after the first `skip`, in order.
    pub fn range(
        &self,
        skip: usize,
        take: usize,
    ) -> impl DoubleEndedIterator<Item = (&[u8], Score)> {
        let end = skip.saturating_add(take).min(self.len());
        let from = self.order.place(skip.min(end));
        let to = self.order.place(end);
        let last = self.order.blocks.len().min(to.0 + 1);

        self.order.blocks[from.0..last]
            .iter()
            .zip(from.0..last)
            .flat_map(move |(block, i)| {
                let start = if i == from.0 { from.1 } else { 0 };
                let end = if i == to.0 { to.1 } else { block.len() };
                &block[start..end]
            })
            .map(|&member| {
                let (score, name) = follow(member);
                (name, score)
            })
    }
}

impl Clone for Ranked {
    fn clone(&self) -> Self {
        let mut copy = Self::default();

        // The pointers have to be to the entries of the copy.
        for (member, score) in self.range(0, self.len()) {
            copy.insert(member, score);
        }

        copy
    }
}
