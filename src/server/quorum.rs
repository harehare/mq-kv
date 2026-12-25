//! `group-size`: a primary serves data only while it is in touch with a majority
//! of its group, so that one cut off from the others stops by itself.
//!
//! In touch means that a replica has applied a `PING` sent less than `LEASE` ago.
//! Counted from when it was sent, not from when the answer came: an answer that
//! was held up on the way says nothing about now.

use crate::position::Offset;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

use super::Store;

/// How long a majority's answer counts for.
const LEASE: Duration = Duration::from_secs(1);
/// Milliseconds between pings in a group, several to a lease.
pub(super) const PING_MS: u64 = 100;

/// The offsets of recent pings and when each was sent, oldest first.
#[derive(Default)]
pub(super) struct Pings(VecDeque<(Offset, Instant)>);

impl Pings {
    pub fn sent(&mut self, offset: Offset) {
        let now = Instant::now();

        while self
            .0
            .pop_front_if(|(_, at)| now.duration_since(*at) > LEASE)
            .is_some()
        {}

        self.0.push_back((offset, now));
    }

    /// When the newest ping within `(after, upto]` was sent.
    pub fn newest(&self, after: Offset, upto: Offset) -> Option<Instant> {
        let found = self.0.iter().rev().find(|(offset, _)| *offset <= upto);
        found
            .filter(|(offset, _)| *offset > after)
            .map(|&(_, at)| at)
    }
}

impl Store {
    /// Replicas that must have a write before it is answered.
    pub(super) fn sync_needed(&self) -> usize {
        // With this server, more than half of the group.
        self.config.sync_replicas.max(self.group_majority())
    }

    /// With this server, what makes more than half of the group.
    fn group_majority(&self) -> usize {
        self.config.group_size.map_or(0, |n| n.get() / 2)
    }

    /// Whether this is a primary of a group that has lost touch with most of it.
    pub(super) fn lacks_quorum(&self) -> bool {
        let needed = self.group_majority();

        if needed == 0 || self.is_replica() {
            return false;
        }

        let in_touch = self
            .replicas
            .values()
            .filter(|r| r.confirmed.is_some_and(|at| at.elapsed() < LEASE))
            .count();
        in_touch < needed
    }
}
