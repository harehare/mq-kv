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
use crate::command::table::{self, Category, Command};
use crate::db::{Bytes, Db};
use crate::replication::SNAPSHOT_END;
use crate::resp::{self, Args};
use crate::slot::Slot;

/// Bytes made at a time. A slot is never split, so a large one makes for more.
const CHUNK: usize = 256 * 1024;
/// Bytes of a copy that may wait to be sent before more are made.
pub(super) const COPY_AHEAD: usize = 1024 * 1024;

/// The same for one that is written to a file, which nothing tells of progress.
const FILE_AHEAD: usize = 16 * 1024 * 1024;
/// For `write_entry`: only a `DEL` removes a key, as a replica's clock may differ.
const KEEP_EXPIRED: u64 = 0;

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
    /// All slots before this one have been sent, `None` once all have.
    next: Option<Slot>,
    /// Keys of later slots already sent, because a command tied them to others.
    early: HashSet<Bytes>,
}

impl Default for Copying {
    fn default() -> Self {
        Self {
            next: Some(Slot::FIRST),
            early: HashSet::new(),
        }
    }
}

impl Copying {
    /// Whether the slot of `key` has been sent.
    fn has_passed(&self, key: &[u8]) -> bool {
        self.next.is_none_or(|next| Slot::of(key) < next)
    }

    fn has(&self, key: &[u8]) -> bool {
        self.has_passed(key) || self.early.contains(key)
    }

    /// Passes on what `commands`, just run, changed.
    fn follow(&mut self, db: &Db, commands: &[Args], out: &mut Vec<u8>) {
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
                        write_entry(out, db, key, object, KEEP_EXPIRED);
                    }
                }
            }

            // Later commands of these find them sent.
            let next = self.next;
            let later = spec
                .keys(command)
                .filter(|key| next.is_some_and(|next| Slot::of(key) >= next));
            self.early.extend(later.map(<[u8]>::to_vec));
        }
    }

    /// Adds the next keys to `out`. `false` once there are no more.
    fn advance(&mut self, db: &Db, out: &mut Vec<u8>) -> bool {
        let target = out.len() + CHUNK;

        while out.len() < target {
            let Some(slot) = self.next.and_then(|next| db.dict.next_used(next)) else {
                return false;
            };

            for (key, object) in db.dict.slot(slot) {
                if !self.early.contains(key) {
                    write_entry(out, db, key, object, KEEP_EXPIRED);
                }
            }

            // There are fewer slots than a `u16` can count.
            self.next = slot.next();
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
    pub(super) fn follow_copies(&mut self, commands: &[Args]) {
        self.follow_file_copies(commands);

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

    /// `follow_copies` for files alone. A replica has no others.
    pub(super) fn follow_file_copies(&mut self, commands: &[Args]) {
        if let Some(copying) = &mut self.file_copies.rewrite
            && let Some(aof) = &mut self.aof
        {
            let mut out = Vec::new();
            copying.follow(&self.db, commands, &mut out);
            aof.write_rewrite(out);
        }

        if let Some(copying) = &mut self.file_copies.backup {
            let mut out = Vec::new();
            copying.follow(&self.db, commands, &mut out);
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
            let more = copying.advance(&self.db, &mut out);
            aof.write_rewrite(out);

            if !more {
                aof.end_rewrite();
                self.file_copies.rewrite = None;
            }
        }

        if backup && let Some(copying) = &mut self.file_copies.backup {
            let mut out = Vec::new();
            let more = copying.advance(&self.db, &mut out);
            self.backups.write(out);

            if !more {
                self.backups.end();
                self.file_copies.backup = None;
            }
        }
    }
}
