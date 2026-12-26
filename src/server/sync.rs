//! Stronger guarantees than asynchronous replication gives.
//!
//! `min-replicas-to-write` refuses writes while too few replicas are answering,
//! which limits what a primary cut off from them can take and later lose.
//!
//! `sync-replicas` holds back every reply that would tell of a write until that
//! many replicas have it: the writer's `OK`, and also what others would read of
//! those keys. Commands keep running; only the sending waits, so the order of
//! replies and pipelining are as ever.

use crate::position::Offset;
use std::collections::{HashMap, VecDeque};

use super::{Store, millis};
use crate::command::Logged;
use crate::command::table::{self, Category, Command, KeyCmd, Spec, TransactionCmd};
use crate::db::{Bytes, now_ms};

/// The writes that not enough replicas are known to have.
#[derive(Default)]
pub(super) struct Unsynced {
    /// The offset that must be reached for each key written.
    keys: HashMap<Bytes, Offset>,
    /// The same, oldest first, to forget them in order.
    order: VecDeque<(Offset, Bytes)>,
    /// Set by a write that names no key, such as `FLUSHALL`: it covers all.
    all: Option<Offset>,
    /// The offset of the newest of them.
    latest: Option<Offset>,
    /// Writes noted so far, to tell whether a command made one.
    pub noted: u64,
}

impl Unsynced {
    /// Treats everything up to `offset` as not yet confirmed.
    pub fn cover_all(&mut self, offset: Offset) {
        self.all = Some(offset);
        self.latest = Some(offset);
    }

    fn forget(&mut self, committed: Offset) {
        while let Some((offset, key)) = self.order.pop_front_if(|(o, _)| *o <= committed) {
            if self.keys.get(&key) == Some(&offset) {
                self.keys.remove(&key);
            }
        }

        self.all = self.all.filter(|&at| at > committed);
        self.latest = self.latest.filter(|&at| at > committed);
    }
}

impl Store {
    /// Notes what a command just sent to the replicas has written.
    pub(super) fn note_unsynced(&mut self, logged: &Logged) {
        if self.sync_needed() == 0 {
            return;
        }

        let command = &logged.args;
        let Some(spec) = command.first().and_then(|name| table::lookup(name)) else {
            return;
        };

        // Messages are not data, and `MULTI` and `EXEC` write nothing.
        if !matches!(spec.category, Category::Write) {
            return;
        }

        let offset = self.offset();
        let unsynced = &mut self.unsynced;
        let mut named = false;

        for key in spec.keys(command) {
            named = true;
            unsynced.keys.insert(key.to_vec(), offset);
            unsynced.order.push_back((offset, key.to_vec()));
        }

        if !named {
            unsynced.all = Some(offset);
        }

        unsynced.latest = Some(offset);
        unsynced.noted += 1;
    }

    /// The offset that enough replicas have applied. `None` if there are not
    /// enough of them to say.
    fn committed(&self) -> Option<Offset> {
        let needed = self.sync_needed();

        if needed == 0 {
            return Some(Offset::MAX);
        }

        let mut acked: Vec<Offset> = self.replicas.values().filter_map(|r| r.acked).collect();
        acked.sort_unstable_by(|a, b| b.cmp(a));
        acked.get(needed - 1).copied()
    }

    /// The offset to reach before the reply to this command may be sent, if it
    /// has to wait. `noted` is `Unsynced::noted` from before it ran.
    pub(super) fn hold_for(&mut self, spec: &Spec, args: &[Bytes], noted: u64) -> Option<Offset> {
        if self.sync_needed() == 0 || self.is_replica() {
            return None;
        }

        let unsynced = &self.unsynced;
        let exec = spec.command == Command::Transaction(TransactionCmd::Exec);
        let data = exec || matches!(spec.category, Category::Read | Category::Write);

        if !data {
            return None;
        }

        // These tell of keys they were not given.
        let any_key = exec
            || matches!(
                spec.command,
                Command::Keys(KeyCmd::Keys | KeyCmd::Scan | KeyCmd::Randomkey | KeyCmd::Dbsize)
            );
        let needed = if unsynced.noted != noted {
            Some(self.offset())
        } else if any_key {
            unsynced.latest
        } else {
            spec.keys(args)
                .filter_map(|key| unsynced.keys.get(key).copied())
                .chain(unsynced.all)
                .max()
        }?;

        if self.committed().is_some_and(|c| needed <= c) {
            return None;
        }

        self.ask_acks = true;
        Some(needed)
    }

    /// Forgets what has been confirmed, returning how far that is.
    pub(super) fn advance_committed(&mut self) -> Option<Offset> {
        let committed = self.committed()?;
        self.unsynced.forget(committed);
        Some(committed)
    }

    /// Takes the offset the last reply must wait for.
    pub(super) fn take_hold(&mut self) -> Option<Offset> {
        self.hold.take()
    }

    /// Replicas that have reported within `min-replicas-max-lag`.
    pub(super) fn good_replicas(&self) -> usize {
        let lag = self.config.min_replicas_max_lag.map(millis);
        let now = now_ms();

        self.replicas
            .values()
            .filter(|r| {
                r.heard
                    .is_some_and(|at| lag.is_none_or(|lag| now.saturating_sub(at) <= lag))
            })
            .count()
    }

    /// Whether writes must be refused for want of replicas.
    pub(super) fn lacks_replicas(&self) -> bool {
        // With fewer than `sync-replicas`, a write could not be confirmed.
        let needed = self.config.min_replicas.max(self.sync_needed());
        needed > 0 && !self.is_replica() && self.good_replicas() < needed
    }

    /// Whether a client's held replies have been given up on.
    pub(super) fn sync_timed_out(&self, since: u64) -> bool {
        let timeout = self.config.sync_timeout.map(millis);
        timeout.is_some_and(|timeout| now_ms().saturating_sub(since) >= timeout)
    }

    /// Held replies can no longer be confirmed, so their clients are closed.
    pub(super) fn abandon_unsynced(&mut self) {
        self.unsynced = Unsynced::default();
        self.abandoned = true;
    }

    /// Whether clients with held replies are to be closed, once.
    pub(super) fn take_abandoned(&mut self) -> bool {
        std::mem::take(&mut self.abandoned)
    }
}
