//! What a stream remembers of its producers, so that an entry sent again is
//! not added again (`XADD ... IDMP`).

use super::StreamId;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

/// For how long an idempotent ID is remembered, and how many of each producer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupConfig {
    /// Seconds an ID is remembered.
    pub duration_s: u32,
    /// IDs remembered of each producer.
    pub max_size: u32,
}

impl DedupConfig {
    /// The longest `duration_s` may be.
    pub const MAX_DURATION_S: u32 = 86_400;
    /// The most `max_size` may be.
    pub const MAX_SIZE: u32 = 10_000;
}

impl Default for DedupConfig {
    fn default() -> Self {
        Self {
            duration_s: 100,
            max_size: 100,
        }
    }
}

/// An idempotent ID, or the name of a producer. Each is held once, and shared
/// by the map and the queue that name it.
type Name = Arc<[u8]>;

#[derive(Clone, Default)]
struct Producer {
    /// The entry each ID added, and when.
    known: HashMap<Name, (StreamId, u64)>,
    /// The same IDs, the oldest first.
    order: VecDeque<Name>,
}

impl Producer {
    /// Forgets the oldest, returning the bytes that held it.
    fn forget_oldest(&mut self) -> usize {
        let Some(iid) = self.order.pop_front() else {
            return 0;
        };
        self.known.remove(&iid);
        known_size(&iid)
    }

    fn oldest_added_at(&self) -> Option<u64> {
        let iid = self.order.front()?;
        self.known.get(iid).map(|&(_, at)| at)
    }
}

/// Bytes an ID takes: itself once, and its places in the map and the queue.
fn known_size(iid: &[u8]) -> usize {
    iid.len() + 2 * size_of::<usize>() + size_of::<(Name, (StreamId, u64))>() + size_of::<Name>()
}

fn producer_size(pid: &[u8]) -> usize {
    pid.len() + 2 * size_of::<usize>() + size_of::<(Name, Producer)>()
}

/// The idempotent IDs a stream has seen, by producer.
#[derive(Clone, Default)]
pub struct Dedup {
    config: DedupConfig,
    producers: HashMap<Name, Producer>,
    /// Bytes held for the producers and their IDs.
    bytes: usize,
    /// IDs ever remembered.
    added: u64,
    /// Entries not added for having been seen.
    duplicates: u64,
    /// The number of producers at which those with nothing left are dropped.
    sweep_at: usize,
}

/// What `XINFO STREAM` tells of it.
pub struct DedupStats {
    /// What it is set to.
    pub config: DedupConfig,
    /// Producers with an ID still remembered.
    pub producers: usize,
    /// IDs still remembered.
    pub ids: usize,
    /// IDs ever remembered.
    pub added: u64,
    /// Entries not added for having been seen.
    pub duplicates: u64,
}

impl Dedup {
    /// One that remembers nothing yet.
    pub fn new(config: DedupConfig) -> Self {
        Self {
            config,
            ..Self::default()
        }
    }

    /// What it is set to.
    pub fn config(&self) -> DedupConfig {
        self.config
    }

    fn expired(&self, added_at: u64, now: u64) -> bool {
        added_at.saturating_add(u64::from(self.config.duration_s) * 1000) <= now
    }

    /// The entry `producer` added under `iid`, if it is still remembered.
    pub fn find(&mut self, producer: &[u8], iid: &[u8], now: u64) -> Option<StreamId> {
        let &(id, added_at) = self.producers.get(producer)?.known.get(iid)?;

        if self.expired(added_at, now) {
            return None;
        }

        self.duplicates += 1;
        Some(id)
    }

    /// Remembers that `producer` added the entry `id` under `iid` at `now`.
    pub fn remember(&mut self, producer: &[u8], iid: &[u8], id: StreamId, now: u64) {
        self.sweep(now);
        let duration = u64::from(self.config.duration_s) * 1000;
        let bytes = &mut self.bytes;
        let held = match self.producers.get_mut(producer) {
            Some(held) => held,
            None => {
                *bytes += producer_size(producer);
                self.producers.entry(producer.into()).or_default()
            }
        };

        // One that has expired may still be here, and is replaced.
        if held.known.contains_key(iid) {
            held.order.retain(|other| **other != *iid);
            held.known.remove(iid);
            *bytes -= known_size(iid);
        }

        while held
            .oldest_added_at()
            .is_some_and(|at| at.saturating_add(duration) <= now)
            || held.order.len() >= self.config.max_size as usize
        {
            *bytes -= held.forget_oldest();
        }

        let iid: Name = iid.into();
        *bytes += known_size(&iid);
        held.order.push_back(iid.clone());
        held.known.insert(iid, (id, now));
        self.added += 1;
    }

    /// Drops the producers that have stopped, now and then: each time there are
    /// twice as many as were left the last time.
    fn sweep(&mut self, now: u64) {
        if self.producers.len() < self.sweep_at.max(64) {
            return;
        }

        let duration = u64::from(self.config.duration_s) * 1000;
        let bytes = &mut self.bytes;
        self.producers.retain(|pid, held| {
            while held
                .oldest_added_at()
                .is_some_and(|at| at.saturating_add(duration) <= now)
            {
                *bytes -= held.forget_oldest();
            }

            let stays = !held.known.is_empty();

            if !stays {
                *bytes -= producer_size(pid);
            }

            stays
        });
        self.sweep_at = self.producers.len() * 2;
    }

    /// The counts, leaving out what has expired at `now`.
    pub fn stats(&self, now: u64) -> DedupStats {
        let live = self.producers.values().map(|held| {
            let known = held.known.values();
            known.filter(|&&(_, at)| !self.expired(at, now)).count()
        });
        let (producers, ids) = live
            .filter(|&ids| ids > 0)
            .fold((0, 0), |(p, i), ids| (p + 1, i + ids));

        DedupStats {
            config: self.config,
            producers,
            ids,
            added: self.added,
            duplicates: self.duplicates,
        }
    }

    /// Each ID remembered, with its producer, the entry and when; those of one
    /// producer in the order they were remembered.
    pub fn records(&self) -> impl Iterator<Item = (&[u8], &[u8], StreamId, u64)> {
        self.producers.iter().flat_map(|(pid, held)| {
            held.order.iter().filter_map(move |iid| {
                let &(id, at) = held.known.get(iid)?;
                Some((&**pid, &**iid, id, at))
            })
        })
    }

    /// The IDs and producers held, expired or not.
    /// How many things it is made of, which tells how long a copy takes.
    pub fn parts(&self) -> usize {
        let ids = self.producers.values().map(|held| held.order.len());
        self.producers.len() + ids.sum::<usize>()
    }

    /// Bytes it takes, itself included.
    pub fn heap_size(&self) -> usize {
        size_of::<Self>() + self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(ms: u64) -> StreamId {
        StreamId::new(ms, 0)
    }

    #[test]
    fn an_id_is_remembered_until_it_is_old() {
        let mut dedup = Dedup::default();
        dedup.remember(b"p", b"a", id(1), 1_000);
        assert_eq!(dedup.find(b"p", b"a", 100_999), Some(id(1)));
        assert_eq!(dedup.find(b"q", b"a", 1_000), None);
        assert_eq!(dedup.find(b"p", b"a", 101_000), None);
        dedup.remember(b"p", b"a", id(2), 101_000);
        assert_eq!(dedup.find(b"p", b"a", 101_000), Some(id(2)));
        assert_eq!(dedup.records().count(), 1);
    }

    #[test]
    fn only_so_many_of_each_producer_are_kept() {
        let mut dedup = Dedup::new(DedupConfig {
            duration_s: 100,
            max_size: 2,
        });

        for (n, iid) in [b"a", b"b", b"c"].into_iter().enumerate() {
            dedup.remember(b"p", iid, id(n as u64), 0);
        }

        assert_eq!(dedup.find(b"p", b"a", 0), None);
        assert_eq!(dedup.find(b"p", b"c", 0), Some(id(2)));
        assert_eq!(dedup.stats(0).ids, 2);
    }

    #[test]
    fn producers_that_stopped_are_dropped_and_their_bytes_given_back() {
        let mut dedup = Dedup::default();

        for n in 0..64_u64 {
            dedup.remember(&n.to_le_bytes(), b"a", id(n), 0);
        }

        dedup.remember(b"new", b"a", id(64), 200_000);
        assert_eq!(dedup.parts(), 2);
        assert_eq!(dedup.bytes, producer_size(b"new") + known_size(b"a"));
    }
}
