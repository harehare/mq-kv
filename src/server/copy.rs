//! Copies of all data, for a replica, a rewritten AOF or a backup. They are made a
//! little at a time so that clients, and the pings a group depends on, never wait
//! for all of it.
//!
//! Keys go out in the order of their hash slots while commands keep running. A
//! change to a key that has been sent is sent too; one to a key still to come is
//! not, as the key goes out later as it is by then.

use std::collections::HashSet;
use std::io;

use super::backlog::mark;
use super::{ClientId, Store};
use crate::aof::{Aof, write_entry};
use crate::cluster::Slots;
use crate::command::table::{self, Category, Command, KeyCmd};
use crate::command::{Logged, encode_in};
use crate::db::{Bytes, Databases, DbIndex, now_ms};
use crate::replication::SNAPSHOT_END;
use crate::resp::Args;
use crate::slot::Slot;

/// Bytes made at a time. A slot is never split, so a large one makes for more.
const CHUNK: usize = 256 * 1024;
/// Bytes of a copy that may wait to be sent before more are made.
pub(super) const COPY_AHEAD: usize = 1024 * 1024;

/// The same for one that is written to a file, which nothing tells of progress.
const FILE_AHEAD: usize = 16 * 1024 * 1024;
/// For `write_entry`: only a `DEL` removes a key, as a replica's clock may differ.
const KEEP_EXPIRED: u64 = 0;

/// Whether `command` moves or empties whole databases.
pub(super) fn empties(command: Command) -> bool {
    matches!(
        command,
        Command::Keys(KeyCmd::Flushdb | KeyCmd::Flushall | KeyCmd::Swapdb)
    )
}

/// The copies being written to files.
#[derive(Default)]
pub(super) struct FileCopies {
    rewrite: Option<Copying>,
    backup: Option<Copying>,
}

impl FileCopies {
    pub fn is_empty(&self) -> bool {
        self.rewrite.is_none() && self.backup.is_none()
    }
}

/// Which of the files being written want more.
struct FilesDue {
    /// The rewritten AOF.
    rewrite: bool,
    backup: bool,
}

/// How far a copy has got.
pub(super) struct Copying {
    /// Only these slots are copied, if said.
    only: Option<Slots>,
    /// All databases and slots before this have been sent, `None` once all
    /// have.
    next: Option<(DbIndex, Slot)>,
    /// Keys of later slots already sent, because a command tied them to others.
    early: HashSet<(DbIndex, Bytes)>,
}

impl Default for Copying {
    fn default() -> Self {
        Self {
            only: None,
            next: Some((DbIndex::FIRST, Slot::FIRST)),
            early: HashSet::new(),
        }
    }
}

impl Copying {
    /// A copy of the keys of `slots` alone.
    pub(super) fn of(slots: Slots) -> Self {
        Self {
            only: Some(slots),
            ..Self::default()
        }
    }

    fn wants(&self, slot: Slot) -> bool {
        self.only.as_ref().is_none_or(|only| only.has(slot))
    }

    /// Whether the slot of `key` has been sent.
    fn has_passed(&self, db: DbIndex, key: &[u8]) -> bool {
        let slot = Slot::of(key);
        self.wants(slot) && self.next.is_none_or(|next| (db, slot) < next)
    }

    fn was_early(&self, db: DbIndex, key: &[u8]) -> bool {
        !self.early.is_empty() && self.early.contains(&(db, key.to_vec()))
    }

    fn has(&self, db: DbIndex, key: &[u8]) -> bool {
        self.has_passed(db, key) || self.was_early(db, key)
    }

    /// Passes on what `commands`, just run, changed.
    pub(super) fn follow(&mut self, dbs: &Databases, commands: &[Logged], out: &mut Vec<u8>) {
        let mut whole = Vec::new();
        let mut mixed = false;

        for command in commands {
            let Some(spec) = table::lookup(&command.args[0]) else {
                continue;
            };

            if spec.category != Category::Write {
                continue;
            }

            // It moves or empties whole databases: there is no telling what has
            // been sent after that, so the copy starts again.
            if empties(spec.command) {
                // A copy of some slots must never empty the other server, which
                // has its own: it is given up instead.
                if self.only.is_none() {
                    Logged::first(vec![b"FLUSHALL".to_vec()]).encode(out);
                    *self = Self::default();
                }

                return;
            }

            let keys = command.keys(spec);

            // What names no key is of no slot.
            if self.only.is_some() && keys.is_empty() {
                continue;
            }
            let sent = keys.iter().filter(|&&(db, key)| self.has(db, key)).count();

            if sent == keys.len() {
                whole.push(command);
            } else {
                mixed |= sent > 0;
            }
        }

        if !mixed {
            for command in whole {
                command.encode(out);
            }

            return;
        }

        // Some command needs keys that are not there yet. As the commands have all
        // run, what they led to is sent in place of every one of them.
        let mut done = HashSet::new();

        for command in commands {
            let Some(spec) = table::lookup(&command.args[0]) else {
                continue;
            };
            let keys = command.keys(spec);

            if spec.category != Category::Write || !keys.iter().any(|&(db, key)| self.has(db, key))
            {
                continue;
            }

            for &(index, key) in &keys {
                if done.insert((index, key)) {
                    encode_in(index, &[b"DEL".to_vec(), key.to_vec()], out);

                    if let Some(object) = dbs[index].dict.peek(key) {
                        write_entry(out, index, &dbs[index], key, object, KEEP_EXPIRED);
                    }
                }
            }

            // Later commands of these find them sent.
            for (db, key) in keys {
                if !self.has_passed(db, key) {
                    self.early.insert((db, key.to_vec()));
                }
            }
        }
    }

    /// Adds the next keys to `out`. `false` once there are no more.
    pub(super) fn advance(&mut self, dbs: &Databases, out: &mut Vec<u8>) -> bool {
        let target = out.len() + CHUNK;

        while out.len() < target {
            let Some((index, from)) = self.next else {
                return false;
            };
            let next_database = || index.next().map(|db| (db, Slot::FIRST));
            let db = &dbs[index];
            let Some(slot) = db.dict.next_used(from) else {
                self.next = next_database();
                continue;
            };

            let wanted = self.wants(slot);

            for (key, object) in db.dict.slot(slot).filter(|_| wanted) {
                if !self.was_early(index, key) {
                    write_entry(out, index, db, key, object, KEEP_EXPIRED);
                }
            }

            self.next = slot.next().map(|slot| (index, slot)).or_else(next_database);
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

    /// Passes what `commands`, just run, changed to all copies being made.
    pub(super) fn follow_copies(&mut self, commands: &[Logged]) {
        self.follow_file_copies(commands);
        self.follow_export(commands);

        for replica in self.replicas.values_mut() {
            if let Some(copying) = &mut replica.copying {
                copying.follow(&self.dbs, commands, &mut replica.stream);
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
            && !copying.advance(&self.dbs, &mut replica.stream)
        {
            // Before the end, so that the copy and what it is called are taken on
            // together.
            mark(&mut replica.stream, backlog.id(), term, offset);
            replica.stream.extend_from_slice(SNAPSHOT_END);
            replica.start = offset;
            replica.copying = None;
            replica.online_since = now_ms();
        }
    }

    /// `follow_copies` for files alone. A replica has no others.
    pub(super) fn follow_file_copies(&mut self, commands: &[Logged]) {
        if let Some(copying) = &mut self.file_copies.rewrite
            && let Some(aof) = &mut self.aof
        {
            let mut out = Vec::new();
            copying.follow(&self.dbs, commands, &mut out);
            aof.write_rewrite(out);
        }

        if let Some(copying) = &mut self.file_copies.backup {
            let mut out = Vec::new();
            copying.follow(&self.dbs, commands, &mut out);
            self.backups.write(out);
        }
    }

    /// Starts rewriting the AOF. There must be one, not being rewritten.
    pub(super) fn begin_rewrite(&mut self) {
        // What is logged already must not be taken for a change made meanwhile.
        self.drain_log();

        if let Some(aof) = &mut self.aof {
            aof.begin_rewrite();
            self.file_copies.rewrite = Some(Copying::default());
        }
    }

    pub(super) fn begin_backup(&mut self, now: u64) -> io::Result<()> {
        self.drain_log();
        self.backups.begin(now)?;
        self.file_copies.backup = Some(Copying::default());
        Ok(())
    }

    /// Forgets copies whose file has failed.
    pub(super) fn drop_failed_copies(&mut self) {
        if !self.aof.as_ref().is_some_and(Aof::is_rewriting) {
            self.file_copies.rewrite = None;
        }

        if !self.backups.is_running() {
            self.file_copies.backup = None;
        }
    }

    /// Whether the files being written are ready for more.
    fn files_due(&self) -> FilesDue {
        let waiting = self.aof.as_ref().map_or(0, Aof::rewrite_waiting);
        FilesDue {
            rewrite: self.file_copies.rewrite.is_some() && waiting < FILE_AHEAD,
            backup: self.file_copies.backup.is_some() && self.backups.waiting() < FILE_AHEAD,
        }
    }

    pub(super) fn has_file_copies_due(&self) -> bool {
        let due = self.files_due();
        due.rewrite || due.backup
    }

    /// Makes some more of the copies that go to files.
    pub(super) fn copy_more_to_files(&mut self) {
        let FilesDue { rewrite, backup } = self.files_due();

        if !rewrite && !backup {
            return;
        }

        // The keys as they are now include everything logged.
        self.drain_log();

        if rewrite
            && let Some(copying) = &mut self.file_copies.rewrite
            && let Some(aof) = &mut self.aof
        {
            let mut out = Vec::new();
            let more = copying.advance(&self.dbs, &mut out);
            aof.write_rewrite(out);

            if !more {
                aof.end_rewrite();
                self.file_copies.rewrite = None;
            }
        }

        if backup && let Some(copying) = &mut self.file_copies.backup {
            let mut out = Vec::new();
            let more = copying.advance(&self.dbs, &mut out);
            self.backups.write(out);

            if !more {
                self.backups.end();
                self.file_copies.backup = None;
            }
        }
    }
}
