//! Terms, after Raft's: each promotion starts a new one, so that a primary that
//! was replaced is not followed again.
//!
//! The term of the data is kept apart from a newer one only heard of, so that an
//! old primary never passes its data off as new.

use crate::position::{Offset, Term};
use std::io;

use super::backlog::{Backlog, new_id};
use super::wait::first_offset;
use super::{ClientId, Store};
use crate::aof::Position;
use crate::resp::Reply;

#[derive(Debug, Clone, Default)]
pub(super) struct Terms {
    /// The term the data was written in. Kept with the offset it goes up to.
    pub data: Term,
    /// The newest term heard of, never less than `data`.
    pub heard: Term,
    /// Whom this server voted for in the term `heard`.
    pub voted: Option<String>,
}

impl Store {
    /// Whether a newer primary has taken this one's place. In a group, a primary
    /// that hears of one becomes a replica instead.
    pub(super) fn is_replaced(&self) -> bool {
        // In a cluster it is the epochs that say who leads.
        self.group.is_none()
            && self.cluster.is_none()
            && self.primary.is_none()
            && self.terms.heard > self.terms.data
    }

    /// Whether the server copies a primary, or in a group, would if it had one.
    pub(super) fn is_replica(&self) -> bool {
        self.upstream.is_some() || self.group.as_ref().is_some_and(|g| !g.leading)
    }

    /// How far the data goes: its term, and the offset within.
    pub(super) fn data_position(&self) -> (Term, Offset) {
        let offset = match &self.upstream {
            Some(upstream) => upstream.applied(),
            None if self.is_replica() => self.held,
            None => self.offset,
        };
        (self.terms.data, offset)
    }

    /// Keeps the newest term heard of and the vote in it, synced to disk.
    pub(super) fn save_vote(&mut self) -> io::Result<()> {
        match &mut self.aof {
            Some(aof) => aof.save_vote(self.terms.heard, self.terms.voted.as_deref()),
            None => Ok(()),
        }
    }

    fn save_vote_or_warn(&mut self) {
        if let Err(e) = self.save_vote() {
            eprintln!("mq-kv: cannot save the term: {e}");
        }
    }

    /// How far the data goes now, without the size of the file that holds it.
    pub(super) fn reached(&self) -> Position {
        let (term, offset) = self.data_position();

        match &self.backlog {
            Some(backlog) => Position {
                term,
                offset,
                history: backlog.id(),
                size: 0,
            },
            // Counts nothing without replicas, so it could mislead later.
            None => Position {
                term,
                offset: if self.group.is_none() && !self.is_replica() {
                    Offset::default()
                } else {
                    offset
                },
                ..Position::default()
            },
        }
    }

    /// Writes down how far the data goes, once the AOF holds that much. Until
    /// then a restart claims less than there is, never more.
    pub(super) fn save_position(&mut self) -> io::Result<()> {
        let mut position = self.reached();

        if self.backlog.is_some()
            && let Some(aof) = &self.aof
        {
            position.size = aof.size();
        }

        if position != self.saved
            && let Some(aof) = &mut self.aof
        {
            aof.save_position(position)?;
            self.saved = position;
        }

        Ok(())
    }

    /// The term after every one heard of, for a server promoted by hand.
    pub(super) fn start_term(&mut self) {
        self.terms.heard = self.terms.heard.next();
        self.terms.data = self.terms.heard;
        self.terms.voted = None;
        self.save_vote_or_warn();
    }

    /// Starts a history of this server's own, on top of the data it has, numbered on
    /// from what it had, whatever the clocks say.
    pub(super) fn begin_history(&mut self) {
        let had = self.data_position().1;
        self.offset = had.max(first_offset());
        let (id, term, offset) = (new_id(), self.terms.data, self.offset);

        match &mut self.backlog {
            Some(backlog) => backlog.begin(id, term, offset),
            None => {
                let limit = self.config.backlog_size;
                self.backlog = Some(Backlog::new(id, term, offset, limit));
            }
        }
    }

    /// Takes on the term of the primary just copied.
    pub(super) fn adopt_term(&mut self, term: Term) {
        self.terms.data = term;

        if term > self.terms.heard {
            self.terms.heard = term;
            self.terms.voted = None;
            self.save_vote_or_warn();
        }
    }

    /// Learns of a newer term. What is known of the primary was for an older one:
    /// from here on nothing may be taken from it, nor reported to it.
    pub(super) fn hear_of(&mut self, term: Term) {
        if term <= self.terms.heard {
            return;
        }

        let was_primary = !self.is_replica();
        self.held = self.data_position().1;
        self.terms.heard = term;
        self.terms.voted = None;
        self.save_vote_or_warn();

        if let Some(group) = &mut self.group {
            group.stop_leading();
            self.primary = None;
            self.upstream = None;
        }

        if was_primary {
            self.stop_failover();
            self.step_down();
        }
    }

    /// Stops being the primary of a group, though none is newer.
    pub(super) fn give_up_leading(&mut self) {
        self.held = self.data_position().1;

        if let Some(group) = &mut self.group {
            group.stop_leading();
        }

        self.step_down();
    }

    /// Refuses a replica that has heard of a newer term than ours, which means
    /// we have been replaced: nothing more is written here.
    pub(super) fn check_term(&mut self, theirs: Term) -> Result<(), Reply> {
        if theirs <= self.terms.data || self.cluster.is_some() {
            return Ok(());
        }

        self.hear_of(theirs);
        Err(Reply::Error(format!(
            "STALETERM this primary is of term {}, you know of {theirs}",
            self.terms.data
        )))
    }

    /// Lets go of everything that counted on this server being the primary.
    pub(super) fn step_down(&mut self) {
        self.doomed.extend(self.replicas.keys().copied());

        // Those that only read would not notice, and go on reading what may be old.
        // Connecting again, they can look for the primary.
        // Those with a command held back are told instead that it did not run.
        if self.group.is_some() {
            let told = |id: &ClientId| self.is_handing_over() && self.is_postponed(*id);
            let leaving: Vec<_> = self
                .sessions
                .keys()
                .copied()
                .filter(|id| !told(id))
                .collect();
            self.doomed.extend(leaving);
        }

        self.replicas.clear();
        self.abort_waits();
        self.abandon_unsynced();
        // Queued writes must not run.
        let ids: Vec<_> = self.sessions.keys().copied().collect();

        for id in ids {
            self.fail_transaction(id);
        }
    }
}
