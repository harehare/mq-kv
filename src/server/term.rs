//! Terms, after Raft's: each promotion starts a new one, so that a primary that
//! was replaced is not followed again.
//!
//! The term of the data is kept apart from a newer one only heard of, so that an
//! old primary never passes its data off as new.

use super::{Close, Store};
use crate::resp::Reply;

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Terms {
    /// The term the data was written in.
    pub data: u64,
    /// A newer term this primary has been told of, or 0.
    pub replaced_by: u64,
}

impl Store {
    /// Whether a newer primary has taken this one's place.
    pub(super) fn is_replaced(&self) -> bool {
        self.primary.is_none() && self.terms.replaced_by > self.terms.data
    }

    /// Keeps the new terms, on disk before anyone is told of them.
    pub(super) fn set_terms(&mut self, terms: Terms) {
        self.terms = terms;

        if let Some(aof) = &mut self.aof
            && let Err(e) = aof.save_terms(terms.data, terms.replaced_by)
        {
            eprintln!("mq-kv: cannot save the term: {e}");
        }
    }

    /// The term after every one heard of, for a server taking over as primary.
    pub(super) fn start_term(&mut self) {
        let data = self.terms.data.max(self.terms.replaced_by) + 1;
        self.set_terms(Terms {
            data,
            replaced_by: 0,
        });
    }

    /// Takes on the term of the primary just copied.
    pub(super) fn adopt_term(&mut self, term: u64) {
        let replaced_by = match self.terms.replaced_by {
            newer if newer > term => newer,
            _ => 0,
        };
        self.set_terms(Terms {
            data: term,
            replaced_by,
        });
    }

    /// Refuses a replica that has data of a newer term than ours, which means we
    /// have been replaced: nothing more is written here.
    pub(super) fn check_term(&mut self, theirs: u64) -> Result<(), Reply> {
        if theirs <= self.terms.data {
            return Ok(());
        }

        if theirs > self.terms.replaced_by {
            self.set_terms(Terms {
                replaced_by: theirs,
                ..self.terms
            });
            self.step_down();
        }

        Err(Reply::Error(format!(
            "STALETERM this primary is of term {}, you have {theirs}",
            self.terms.data
        )))
    }

    /// Lets go of everything that counted on this server being the primary.
    fn step_down(&mut self) {
        for id in self.replicas.keys() {
            if let Some(session) = self.sessions.get_mut(id) {
                session.close = Some(Close::Now);
            }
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
