//! The initial copy for a replica, made a little at a time so that clients, and
//! the pings a group depends on, never wait for all of it.
//!
//! Keys go out in the order of their hash slots while commands keep running. A
//! change to a key that has been sent is sent too; one to a key still to come is
//! not, as the key goes out later as it is by then.

use std::collections::HashSet;

use super::backlog::mark;
use super::{ClientId, Store};
use crate::aof::write_entry;
use crate::command::table::{self, Category, Command};
use crate::db::{Bytes, Db, now_ms};
use crate::replication::SNAPSHOT_END;
use crate::resp::{self, Args};
use crate::slot::key_slot;

/// Bytes made at a time. A slot is never split, so a large one makes for more.
const CHUNK: usize = 256 * 1024;
/// Bytes of a copy that may wait to be sent before more are made.
pub(super) const COPY_AHEAD: usize = 1024 * 1024;

/// How far a copy has got.
#[derive(Default)]
pub(super) struct Copying {
    /// All slots before this one have been sent.
    next: u16,
    /// Keys of later slots already sent, because a command tied them to others.
    early: HashSet<Bytes>,
}

impl Copying {
    fn has(&self, key: &[u8]) -> bool {
        key_slot(key) < self.next || self.early.contains(key)
    }

    /// Passes on what `commands`, just run, changed.
    fn follow(&mut self, db: &Db, commands: &[Args], out: &mut Vec<u8>) {
        let now = now_ms();
        let mut whole = Vec::new();
        let mut mixed = false;

        for command in commands {
            let Some(spec) = table::lookup(&command[0]) else {
                continue;
            };

            if spec.category != Category::Write {
                continue;
            }

            let sent = spec.keys(command).filter(|key| self.has(key)).count();

            match spec.keys(command).count() {
                // `FLUSHALL`: there is little left, so it starts again.
                0 => {
                    resp::encode_command(command, out);
                    *self = Self::default();
                    return;
                }
                all if sent == all => whole.push(command),
                _ => mixed |= sent > 0,
            }
        }

        if !mixed {
            for command in whole {
                resp::encode_command(command, out);
            }

            return;
        }

        // Some command needs keys that are not there yet. As the commands have all
        // run, what they led to is sent in place of every one of them.
        let mut done = HashSet::new();

        for command in commands {
            let Some(spec) = table::lookup(&command[0]) else {
                continue;
            };

            if spec.category != Category::Write || !spec.keys(command).any(|key| self.has(key)) {
                continue;
            }

            for key in spec.keys(command) {
                if done.insert(key) {
                    resp::encode_command(&[b"DEL".to_vec(), key.to_vec()], out);

                    if let Some(object) = db.dict.peek(key) {
                        write_entry(out, db, key, object, now);
                    }
                }
            }

            // Later commands of these find them sent.
            let later = spec.keys(command).filter(|key| key_slot(key) >= self.next);
            self.early.extend(later.map(<[u8]>::to_vec));
        }
    }

    /// Adds the next keys to `out`. `false` once there are no more.
    fn advance(&mut self, db: &Db, out: &mut Vec<u8>) -> bool {
        let now = now_ms();
        let target = out.len() + CHUNK;

        while out.len() < target {
            let Some(slot) = db.dict.next_used(self.next) else {
                return false;
            };

            for (key, object) in db.dict.slot(slot) {
                if !self.early.contains(key) {
                    write_entry(out, db, key, object, now);
                }
            }

            // There are fewer slots than a `u16` can count.
            self.next = slot + 1;
        }

        true
    }
}

impl Store {
    /// Replicas whose copy is not finished.
    pub(super) fn copying(&self) -> Vec<ClientId> {
        let copying = self.replicas.iter().filter(|(_, r)| r.copying.is_some());
        copying.map(|(&id, _)| id).collect()
    }

    /// Whether a replica still being copied to needs this command: those that
    /// write go through `follow_copies`.
    pub(super) fn is_for_copies(command: &Args) -> bool {
        table::lookup(&command[0]).is_none_or(|s| {
            s.category != Category::Write && !matches!(s.command, Command::Transaction(_))
        })
    }

    /// Sends what `commands`, just run, changed to replicas being copied to.
    pub(super) fn follow_copies(&mut self, commands: &[Args]) {
        for replica in self.replicas.values_mut() {
            if let Some(copying) = &mut replica.copying {
                copying.follow(&self.db, commands, &mut replica.stream);
            }
        }
    }

    /// Makes some more of the copy for a replica.
    pub(super) fn copy_more(&mut self, id: ClientId) {
        // The keys as they are now include everything logged.
        self.drain_log();
        let (offset, term) = (self.offset, self.terms.data);

        let (Some(replica), Some(backlog)) = (self.replicas.get_mut(&id), &self.backlog) else {
            return;
        };

        if let Some(copying) = &mut replica.copying
            && !copying.advance(&self.db, &mut replica.stream)
        {
            // Before the end, so that the copy and what it is called are taken on
            // together.
            mark(&mut replica.stream, backlog.id(), term, offset);
            replica.stream.extend_from_slice(SNAPSHOT_END);
            replica.start = offset;
            replica.copying = None;
        }
    }
}
