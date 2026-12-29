//! An append-only log of entries, read by position or through consumer groups,
//! which remember what each of their consumers has been given and not yet
//! acknowledged.

mod dedup;
mod node;

pub use dedup::{Dedup, DedupConfig, DedupStats};
pub use node::Fields;
use node::Node;

use crate::footprint::Samples;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use crate::db::Bytes;

/// The most fields an entry may have, as many as its pack can count.
pub const MAX_FIELDS: usize = u16::MAX as usize / 2;

/// One more of something counted, stopping where the number can still be read
/// back: counts are logged, and read as signed numbers.
pub fn count_up(n: u64) -> u64 {
    n.saturating_add(1).min(i64::MAX.unsigned_abs())
}

/// Where an entry is in its stream: the time it was added, and a number that
/// tells apart those added in the same millisecond.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    /// Milliseconds since the Unix epoch.
    pub ms: u64,
    /// Order within the millisecond.
    pub seq: u64,
}

impl StreamId {
    /// Before every entry; no entry has it.
    pub const MIN: Self = Self::new(0, 0);
    /// The last there could be.
    pub const MAX: Self = Self::new(u64::MAX, u64::MAX);

    /// The ID `ms-seq`.
    pub const fn new(ms: u64, seq: u64) -> Self {
        Self { ms, seq }
    }

    /// The one right after, unless this is `MAX`.
    pub fn next(self) -> Option<Self> {
        match self.seq.checked_add(1) {
            Some(seq) => Some(Self { seq, ..self }),
            None => Some(Self::new(self.ms.checked_add(1)?, 0)),
        }
    }

    /// The one right before, unless this is `MIN`.
    pub fn previous(self) -> Option<Self> {
        match self.seq.checked_sub(1) {
            Some(seq) => Some(Self { seq, ..self }),
            None => Some(Self::new(self.ms.checked_sub(1)?, u64::MAX)),
        }
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

/// What a consumer is called: one copy, shared by all it has pending.
pub type ConsumerName = Arc<[u8]>;

/// An entry given to a consumer and not yet acknowledged.
#[derive(Debug, Clone)]
pub struct Pending {
    /// Who has it.
    pub consumer: ConsumerName,
    /// When it was last given out, in ms.
    pub delivered_at: u64,
    /// How often it has been given out.
    pub deliveries: u64,
}

/// One reader of a group.
#[derive(Debug, Clone, Default)]
pub struct Consumer {
    /// When it last asked for anything, in ms.
    pub seen_at: u64,
    /// When it last got an entry, if ever.
    pub active_at: Option<u64>,
    /// The entries it has, as in the group's `pending`.
    pending: BTreeSet<StreamId>,
}

impl Consumer {
    /// The entries it has not acknowledged, oldest first.
    pub fn pending(&self) -> &BTreeSet<StreamId> {
        &self.pending
    }
}

/// Readers that share a stream between them.
#[derive(Debug, Clone, Default)]
pub struct Group {
    /// New entries are those after this one.
    pub last_delivered: StreamId,
    /// How many entries of the stream's whole life are up to
    /// `last_delivered`, if that is known.
    pub entries_read: Option<u64>,
    /// Kept with each consumer's set, so changed only through methods.
    pending: BTreeMap<StreamId, Pending>,
    consumers: BTreeMap<ConsumerName, Consumer>,
    /// The pending entries by when each was last given out. Made when first
    /// asked for, as most groups never are.
    by_age: Option<BTreeSet<(u64, StreamId)>>,
}

impl Group {
    /// A group that has been given entries up to `last_delivered`.
    pub fn new(last_delivered: StreamId, entries_read: Option<u64>) -> Self {
        Self {
            last_delivered,
            entries_read,
            ..Self::default()
        }
    }

    /// Every entry not acknowledged, oldest first.
    pub fn pending(&self) -> &BTreeMap<StreamId, Pending> {
        &self.pending
    }

    /// The consumers, by name.
    pub fn consumers(&self) -> &BTreeMap<ConsumerName, Consumer> {
        &self.consumers
    }

    /// Finds or adds a consumer, noting that it was heard from. True if new.
    pub fn touch(&mut self, name: &[u8], now: u64) -> bool {
        if let Some(consumer) = self.consumers.get_mut(name) {
            consumer.seen_at = now;
            return false;
        }

        let consumer = Consumer {
            seen_at: now,
            ..Consumer::default()
        };
        self.consumers.insert(name.into(), consumer);
        true
    }

    /// Makes `id` pending for a consumer, taking it from whoever had it.
    pub fn assign(&mut self, id: StreamId, consumer: &[u8], delivered_at: u64, deliveries: u64) {
        self.acknowledge(id);
        let name = match self.consumers.get_key_value(consumer) {
            Some((name, _)) => name.clone(),
            None => consumer.into(),
        };
        let held = self.consumers.entry(name.clone()).or_default();
        held.pending.insert(id);
        let pending = Pending {
            consumer: name,
            delivered_at,
            deliveries,
        };
        self.pending.insert(id, pending);

        if let Some(by_age) = &mut self.by_age {
            by_age.insert((delivered_at, id));
        }
    }

    /// Up to `count` pending entries last given out at `cutoff` or before, the
    /// longest ago first. Those that `exists` denies are passed over, then and
    /// later.
    pub fn idle_since(
        &mut self,
        cutoff: u64,
        count: usize,
        exists: impl Fn(StreamId) -> bool,
    ) -> Vec<StreamId> {
        let pending = &self.pending;
        let by_age = self.by_age.get_or_insert_with(|| {
            let ages = pending.iter().map(|(&id, p)| (p.delivered_at, id));
            ages.collect()
        });
        let (mut found, mut gone) = (Vec::new(), Vec::new());

        for &(at, id) in by_age.range(..=(cutoff, StreamId::MAX)) {
            if found.len() >= count {
                break;
            }

            if exists(id) {
                found.push(id);
            } else {
                gone.push((at, id));
            }
        }

        for old in gone {
            by_age.remove(&old);
        }

        found
    }

    /// When the longest waiting of the pending entries was given out, if
    /// `idle_since` has been asked.
    pub fn oldest_delivery(&self) -> Option<u64> {
        let oldest = self.by_age.as_ref()?.first();
        oldest.map(|&(at, _)| at)
    }

    /// Notes that a consumer was given something.
    pub fn mark_active(&mut self, name: &[u8], now: u64) {
        if let Some(consumer) = self.consumers.get_mut(name) {
            consumer.active_at = Some(now);
        }
    }

    /// Forgets a pending entry; false if it was not pending.
    pub fn acknowledge(&mut self, id: StreamId) -> bool {
        let Some(pending) = self.pending.remove(&id) else {
            return false;
        };

        if let Some(consumer) = self.consumers.get_mut(&*pending.consumer) {
            consumer.pending.remove(&id);
        }

        if let Some(by_age) = &mut self.by_age {
            by_age.remove(&(pending.delivered_at, id));
        }

        true
    }

    /// Removes a consumer and what it had pending, returning how much that was.
    pub fn remove_consumer(&mut self, name: &[u8]) -> usize {
        let Some(consumer) = self.consumers.remove(name) else {
            return 0;
        };

        for &id in &consumer.pending {
            let removed = self.pending.remove(&id);

            if let (Some(by_age), Some(pending)) = (&mut self.by_age, removed) {
                by_age.remove(&(pending.delivered_at, id));
            }
        }

        consumer.pending.len()
    }
}

/// What to cut a stream down to.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Trim {
    /// At most this many of the newest.
    MaxLen(u64),
    /// Nothing older than this.
    MinId(StreamId),
}

/// A stream: its entries, and the groups reading them.
#[derive(Clone, Default)]
pub struct Stream {
    /// What has been added.
    pub log: EntryLog,
    /// The consumer groups, by name.
    pub groups: BTreeMap<Bytes, Group>,
    /// The idempotent IDs seen, for a stream that has been given any.
    pub dedup: Option<Box<Dedup>>,
}

impl Stream {
    /// Bytes it holds on the heap. Those of the trees themselves are judged
    /// from the size of what they hold.
    pub fn heap_size(&self, samples: Samples) -> usize {
        // A node of a tree has room for 11, and appending leaves them with 6.
        let slot = size_of::<(StreamId, Node)>() * 11 / 6;
        let nodes = self.log.nodes.values().map(|n| slot + n.heap_size());
        let groups = self.groups.iter().map(|(name, group)| {
            // The names are those of the consumers, counted with them.
            let pending = group
                .pending
                .values()
                .map(|_| size_of::<(StreamId, Pending)>() + size_of::<StreamId>());
            let aged = group.by_age.as_ref().map_or(0, BTreeSet::len);
            let consumers = group
                .consumers
                .keys()
                .map(|c| size_of::<(ConsumerName, Consumer)>() + c.len());
            size_of::<(Bytes, Group)>()
                + name.capacity()
                + samples.total(group.pending.len(), pending)
                + consumers.sum::<usize>()
                + aged * size_of::<(u64, StreamId)>()
        });
        let dedup = self.dedup.as_ref().map_or(0, |d| d.heap_size());
        samples.total(self.log.nodes.len(), nodes) + groups.sum::<usize>() + dedup
    }

    /// How many things it is made of, which tells how long a copy takes.
    pub fn parts(&self) -> usize {
        let groups = self.groups.values();
        let held = groups.map(|group| 1 + group.pending.len() + group.consumers.len());
        let dedup = self.dedup.as_ref().map_or(0, |d| d.parts());
        self.log.len() + held.sum::<usize>() + dedup
    }

    /// A group to change, with the entries it reads.
    pub fn group_mut(&mut self, name: &[u8]) -> Option<(&EntryLog, &mut Group)> {
        Some((&self.log, self.groups.get_mut(name)?))
    }
}

/// Entries in the order of their IDs, and what is remembered of those gone.
#[derive(Clone, Default)]
pub struct EntryLog {
    /// The entries, in runs, each under its base ID. No run is empty.
    nodes: BTreeMap<StreamId, Node>,
    /// Entries now held.
    len: usize,
    /// The newest ID ever added, which new ones must be after.
    last_id: StreamId,
    /// The newest ID ever deleted by name, for working out how far behind a
    /// group is.
    max_deleted: StreamId,
    /// Entries ever added.
    added: u64,
}

impl EntryLog {
    /// Entries now held.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether it holds no entry. It stays a stream all the same.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The newest ID ever added.
    pub fn last_id(&self) -> StreamId {
        self.last_id
    }

    /// The newest ID ever deleted by name.
    pub fn max_deleted(&self) -> StreamId {
        self.max_deleted
    }

    /// Entries ever added.
    pub fn added(&self) -> u64 {
        self.added
    }

    /// The ID an entry added at `now` gets: the time, or if the clock has not
    /// passed the newest entry, the one after it.
    pub fn next_id(&self, now: u64) -> Option<StreamId> {
        if now > self.last_id.ms {
            Some(StreamId::new(now, 0))
        } else {
            self.last_id.next()
        }
    }

    /// Adds an entry after all others; false if `id` is not after them. `fields`
    /// are names and values in turn, at most `MAX_FIELDS` of each.
    pub fn append<'a>(&mut self, id: StreamId, fields: impl IntoIterator<Item = &'a [u8]>) -> bool {
        if id <= self.last_id {
            return false;
        }

        let fields: Vec<&[u8]> = fields.into_iter().collect();
        let fitted = self.nodes.iter_mut().next_back();
        let fitted = fitted.is_some_and(|(&base, node)| node.push(base, id, &fields));

        if !fitted {
            let mut node = Node::new(&fields);
            node.push(id, id, &fields);
            self.nodes.insert(id, node);
        }

        self.len += 1;
        self.last_id = id;
        self.added = count_up(self.added);
        true
    }

    /// Changes what `XSETID` changes. False if an entry is newer than `last`.
    pub fn set_counters(
        &mut self,
        last: StreamId,
        added: Option<u64>,
        max_deleted: Option<StreamId>,
    ) -> bool {
        if self.last_entry().is_some_and(|(top, _)| last < top) {
            return false;
        }

        self.last_id = last;
        self.added = added.unwrap_or(self.added);
        self.max_deleted = max_deleted.unwrap_or(self.max_deleted);
        true
    }

    /// The node that would hold `id`: the last whose base is not after it.
    fn node_of(&self, id: StreamId) -> Option<(StreamId, &Node)> {
        let (&base, node) = self.nodes.range(..=id).next_back()?;
        Some((base, node))
    }

    /// Whether there is an entry with this ID.
    pub fn contains(&self, id: StreamId) -> bool {
        self.get(id).is_some()
    }

    /// The fields and values of an entry.
    pub fn get(&self, id: StreamId) -> Option<Fields<'_>> {
        let (base, node) = self.node_of(id)?;
        let (found, fields) = node.entries(base).find(|&(found, _)| found >= id)?;
        (found == id).then_some(fields)
    }

    /// The entries from `start` to `end`, both included, oldest first.
    pub fn range(
        &self,
        start: StreamId,
        end: StreamId,
    ) -> impl Iterator<Item = (StreamId, Fields<'_>)> {
        let first = self.node_of(start).map_or(start, |(base, _)| base);
        // `BTreeMap::range` panics if the start is after the end.
        let nodes = (first <= end).then(|| self.nodes.range(first..=end));
        nodes
            .into_iter()
            .flatten()
            .flat_map(|(&base, node)| node.entries(base))
            .skip_while(move |&(id, _)| id < start)
            .take_while(move |&(id, _)| id <= end)
    }

    /// As `range`, newest first.
    pub fn range_back(
        &self,
        start: StreamId,
        end: StreamId,
    ) -> impl Iterator<Item = (StreamId, Fields<'_>)> {
        let nodes = self.nodes.range(..=end).rev();
        nodes
            // A node can only be read forwards.
            .flat_map(|(&base, node)| node.entries(base).collect::<Vec<_>>().into_iter().rev())
            .skip_while(move |&(id, _)| id > end)
            .take_while(move |&(id, _)| id >= start)
    }

    /// The entries after `id`.
    pub fn after(&self, id: StreamId) -> impl Iterator<Item = (StreamId, Fields<'_>)> {
        let entries = id.next().map(|next| self.range(next, StreamId::MAX));
        entries.into_iter().flatten()
    }

    fn first_entry(&self) -> Option<(StreamId, Fields<'_>)> {
        self.range(StreamId::MIN, StreamId::MAX).next()
    }

    fn last_entry(&self) -> Option<(StreamId, Fields<'_>)> {
        let (&base, node) = self.nodes.last_key_value()?;
        node.entries(base).last()
    }

    /// Removes an entry by name; false if there was none.
    pub fn delete(&mut self, id: StreamId) -> bool {
        let Some((&base, node)) = self.nodes.range_mut(..=id).next_back() else {
            return false;
        };

        if !node.remove(base, id) {
            return false;
        }

        if node.len() == 0 {
            self.nodes.remove(&base);
        }

        self.len -= 1;
        self.max_deleted = self.max_deleted.max(id);
        true
    }

    /// Removes the oldest entries as `trim` asks, returning how many.
    pub fn trim(&mut self, trim: Trim) -> usize {
        let before = self.len;

        while let Some(mut first) = self.nodes.first_entry() {
            let base = *first.key();
            let node = first.get_mut();
            let excess = match trim {
                Trim::MaxLen(len) => {
                    let over = (self.len as u64).saturating_sub(len);
                    usize::try_from(over).map_or(node.len(), |over| over.min(node.len()))
                }
                Trim::MinId(id) => node.entries(base).take_while(|&(e, _)| e < id).count(),
            };
            self.len -= excess;

            if excess < node.len() {
                if excess > 0 {
                    node.remove_first(base, excess);
                }

                break;
            }

            first.remove();
        }

        before - self.len
    }

    fn first_id(&self) -> StreamId {
        self.first_entry().map_or(StreamId::MIN, |(id, _)| id)
    }

    /// Whether an entry from `from` on may have been deleted by name, so that
    /// entries can no longer be counted from there.
    fn deleted_from(&self, from: StreamId) -> bool {
        !self.is_empty() && self.max_deleted != StreamId::MIN && from <= self.max_deleted
    }

    /// How many entries of the stream's whole life are up to `id`, if that can
    /// be told, as Valkey works it out.
    pub fn entries_up_to(&self, id: StreamId) -> Option<u64> {
        if self.added == 0 {
            return Some(0);
        }

        if self.is_empty() && id <= self.last_id {
            return Some(self.added);
        }

        if id >= self.last_id {
            return (id == self.last_id).then_some(self.added);
        }

        let (first, len) = (self.first_id(), self.len as u64);

        if self.max_deleted >= first {
            None
        } else if id < first {
            self.added.checked_sub(len)
        } else if id == first {
            self.added.checked_sub(len).map(|n| n + 1)
        } else {
            None
        }
    }

    /// How many entries a group has yet to be given, if that can be told.
    ///
    /// Below 0 if the group was said to have read more than there ever was.
    pub fn lag(&self, group: &Group) -> Option<i64> {
        if self.added == 0 {
            return Some(0);
        }

        let read = match group.entries_read {
            Some(_) if self.deleted_from(group.last_delivered) => None,
            // It has read nothing of what is left.
            Some(_) if self.is_empty() || group.last_delivered < self.first_id() => {
                return i64::try_from(self.len).ok();
            }
            read => read,
        };
        let read = read.or_else(|| self.entries_up_to(group.last_delivered))?;
        Some(self.added.wrapping_sub(read) as i64)
    }

    /// Records that `group` has now been given entries up to `id`.
    pub fn advance(&self, group: &mut Group, id: StreamId) {
        group.entries_read = match group.entries_read {
            Some(read) if !self.deleted_from(group.last_delivered) => Some(count_up(read)),
            _ if self.added > 0 => self.entries_up_to(id),
            read => read,
        };
        group.last_delivered = id;
    }
}
