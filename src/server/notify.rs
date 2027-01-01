//! Keyspace notifications: events published when keys change, expire or are
//! evicted, on `__keyspace@0__:<key>` and `__keyevent@0__:<event>`.

mod events;

use self::events::{Told, events};
use super::Store;
use crate::command::table::{Command, KeyCmd};
use crate::command::{CopyArgs, Logged, Removal};
use crate::db::Bytes;
use crate::db::Came;
use crate::db::DbIndex;
use crate::resp::{Args, Reply};

/// Which channels to publish on.
const KEYSPACE: u16 = 1 << 0;
const KEYEVENT: u16 = 1 << 1;
/// Which events to publish.
pub(super) const GENERIC: u16 = 1 << 2;
const STRING: u16 = 1 << 3;
const LIST: u16 = 1 << 4;
const SET: u16 = 1 << 5;
const HASH: u16 = 1 << 6;
const ZSET: u16 = 1 << 7;
const STREAM: u16 = 1 << 11;
pub(super) const EXPIRED: u16 = 1 << 8;
pub(super) const EVICTED: u16 = 1 << 9;
const MODULE: u16 = 1 << 10;
const PATHHASH: u16 = 1 << 12;
/// Neither of these is among what `A` stands for, as in Valkey.
const NEW: u16 = 1 << 13;
const KEYMISS: u16 = 1 << 14;

/// What `A` stands for, in the order `CONFIG GET` spells them.
const ALL: [(char, u16); 11] = [
    ('g', GENERIC),
    ('$', STRING),
    ('l', LIST),
    ('s', SET),
    ('h', HASH),
    ('z', ZSET),
    ('x', EXPIRED),
    ('e', EVICTED),
    ('t', STREAM),
    ('d', MODULE),
    ('p', PATHHASH),
];

/// Reads a `notify-keyspace-events` value such as `KEA` or `Ex`.
pub(super) fn parse(text: &str) -> Option<u16> {
    text.chars().try_fold(0, |flags, c| {
        let flag = match c {
            'A' => ALL.iter().fold(0, |all, &(_, f)| all | f),
            'K' => KEYSPACE,
            'E' => KEYEVENT,
            'n' => NEW,
            'm' => KEYMISS,
            _ => ALL.iter().find(|&&(name, _)| name == c)?.1,
        };
        Some(flags | flag)
    })
}

/// The canonical spelling of `flags`.
pub(super) fn describe(flags: u16) -> String {
    let every = ALL.iter().all(|&(_, f)| flags & f != 0);
    let mut out = if every {
        "A".to_string()
    } else {
        ALL.iter()
            .filter(|&&(_, f)| flags & f != 0)
            .map(|&(name, _)| name)
            .collect()
    };

    for (name, flag) in [('n', NEW), ('K', KEYSPACE), ('E', KEYEVENT), ('m', KEYMISS)] {
        if flags & flag != 0 {
            out.push(name);
        }
    }

    out
}

impl Store {
    fn publish_event(&mut self, db: DbIndex, class: u16, name: &str, key: &[u8]) {
        let flags = self.config.notify;

        if flags & class == 0 {
            return;
        }

        if flags & KEYSPACE != 0 {
            let mut channel = format!("__keyspace@{db}__:").into_bytes();
            channel.extend_from_slice(key);
            self.pubsub.publish(&channel, name.as_bytes());
        }

        if flags & KEYEVENT != 0 {
            let channel = format!("__keyevent@{db}__:{name}");
            self.pubsub.publish(channel.as_bytes(), key);
        }
    }

    /// Has the keys that commands make or miss recorded, if they are to be told.
    pub(super) fn listen(&mut self) {
        if self.config.notify & (NEW | KEYMISS) != 0 && !self.is_replica() {
            DbIndex::all().for_each(|db| self.dbs[db].heard.listen());
        }
    }

    fn publish_heard(&mut self) {
        if self.config.notify & (NEW | KEYMISS) == 0 {
            return;
        }

        for db in DbIndex::all() {
            for (came, key) in self.dbs[db].heard.take() {
                let (class, name) = match came {
                    Came::Made => (NEW, "new"),
                    Came::Missed => (KEYMISS, "keymiss"),
                };
                self.publish_event(db, class, name, &key);
            }
        }
    }

    /// Announces the keys and fields found to have expired, or evicted.
    pub(super) fn publish_removals(&mut self) {
        for removal in self.log.take_removals() {
            self.publish_event(removal.db, removal.class, removal.name, &removal.key);
        }
    }

    /// Announces what `command` did, given what it added to the log.
    pub(super) fn notify(
        &mut self,
        db: DbIndex,
        command: Command,
        args: &[Bytes],
        reply: &Reply,
        from: usize,
    ) {
        let to = self.log.commands().len();
        self.notify_logged(db, command, args, reply, from..to);
    }

    /// Like `notify`, for a command whose changes are `logged` in the log.
    pub(super) fn notify_logged(
        &mut self,
        db: DbIndex,
        command: Command,
        args: &[Bytes],
        reply: &Reply,
        logged: std::ops::Range<usize>,
    ) {
        if self.config.notify == 0 || self.is_replica() {
            return;
        }

        // Removals of what had expired are logged too, but announced apart.
        let expiries = self.log.removals();
        let changes: Vec<Args> = self.log.commands()[logged]
            .iter()
            .filter(|c| !expiries.iter().any(|removal| is_removal(c, removal)))
            .map(|c| c.args.clone())
            .collect();
        self.publish_removals();
        self.publish_heard();

        if changes.is_empty() {
            return;
        }

        match command {
            // These two reach into another database.
            Command::Keys(KeyCmd::Move) => {
                if let [_, key, to] = args
                    && let Some(to) = DbIndex::parse(to)
                {
                    self.publish_event(db, GENERIC, "move_from", key);
                    self.publish_event(to, GENERIC, "move_to", key);
                }
            }
            Command::Keys(KeyCmd::Copy) => {
                if let Ok(copy) = CopyArgs::parse(args) {
                    let to = copy.db.unwrap_or(db);
                    self.publish_event(to, GENERIC, "copy_to", copy.to);
                }
            }
            _ => {
                let told = events(command, args, reply, &changes);
                self.publish_all(db, told);
            }
        }
    }

    fn publish_all(&mut self, db: DbIndex, told: Told) {
        for e in told.events {
            self.publish_event(db, e.class, e.name, &e.key);
        }

        if let Some(key) = told.emptied
            && self.dbs[db].value(key).is_none()
        {
            self.publish_event(db, GENERIC, "del", key);
        }

        if let Some(e) = told.then {
            self.publish_event(db, e.class, e.name, &e.key);
        }
    }
}

/// Whether `command` is the logged form of the expiry `removal`.
fn is_removal(command: &Logged, removal: &Removal) -> bool {
    let logged_as: &[u8] = if removal.name == "hexpired" {
        b"HDEL"
    } else {
        b"DEL"
    };
    command.db == removal.db
        && command.args.len() > 1
        && command.args[0] == logged_as
        && command.args[1] == removal.key
}
