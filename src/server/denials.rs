//! `ACL LOG`: what clients were refused, so that a wrong rule or an attack can
//! be seen.

use std::collections::VecDeque;

use super::{ClientId, Store};
use crate::acl::{Denial, Reason};
use crate::db::now_ms;
use crate::resp::Reply;

/// Entries kept.
const ENTRIES: usize = 128;
/// Bytes kept of a name that a client gave.
const NAME: usize = 128;
/// The same again within this many milliseconds only adds to the count.
const TOGETHER: u64 = 60_000;

/// Where a command came from.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Origin {
    Client,
    Transaction,
    Script,
}

struct Entry {
    id: u64,
    count: u64,
    reason: Reason,
    origin: Origin,
    object: Vec<u8>,
    user: Vec<u8>,
    client: String,
    created: u64,
    updated: u64,
}

/// The latest refusals.
#[derive(Default)]
pub(super) struct Denials {
    /// Newest first.
    entries: VecDeque<Entry>,
    next: u64,
}

fn shortened(name: &[u8]) -> Vec<u8> {
    name[..name.len().min(NAME)].to_vec()
}

impl Entry {
    fn reply(&self, now: u64) -> Reply {
        let bulk = |s: &str| Reply::Bulk(s.as_bytes().to_vec());
        let reason = match self.reason {
            Reason::Auth => "auth",
            Reason::Command => "command",
            Reason::Key => "key",
            Reason::Channel => "channel",
            Reason::Database => "database",
        };
        let origin = match self.origin {
            Origin::Client => "toplevel",
            Origin::Transaction => "multi",
            Origin::Script => "script",
        };
        let age = now.saturating_sub(self.updated) as f64 / 1000.0;
        Reply::Map(vec![
            bulk("count"),
            Reply::count(self.count),
            bulk("reason"),
            bulk(reason),
            bulk("context"),
            bulk(origin),
            bulk("object"),
            Reply::Bulk(self.object.clone()),
            bulk("username"),
            Reply::Bulk(self.user.clone()),
            bulk("age-seconds"),
            Reply::Double(age.to_string().into_bytes()),
            bulk("client-info"),
            bulk(&self.client),
            bulk("entry-id"),
            Reply::count(self.id),
            bulk("timestamp-created"),
            Reply::count(self.created),
            bulk("timestamp-last-updated"),
            Reply::count(self.updated),
        ])
    }
}

impl Denials {
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn reply(&self, count: usize) -> Reply {
        let now = now_ms();
        let entries = self.entries.iter().take(count);
        Reply::Array(entries.map(|entry| entry.reply(now)).collect())
    }

    fn add(&mut self, new: Entry) {
        let same = self.entries.iter().position(|old| {
            old.reason == new.reason
                && old.origin == new.origin
                && old.object == new.object
                && old.user == new.user
                && new.created.saturating_sub(old.updated) <= TOGETHER
        });

        if let Some(mut old) = same.and_then(|at| self.entries.remove(at)) {
            old.count += 1;
            old.updated = new.updated;
            old.client = new.client;
            self.entries.push_front(old);
            return;
        }

        self.entries.push_front(Entry {
            id: self.next,
            ..new
        });
        self.next += 1;
        self.entries.truncate(ENTRIES);
    }
}

impl Store {
    /// Notes that a client was refused something, as `user`.
    pub(super) fn note_denial(
        &mut self,
        id: ClientId,
        user: &[u8],
        denial: &Denial,
        origin: Origin,
    ) {
        let denied = &mut self.stats.denied;
        *match denial.reason {
            Reason::Auth => &mut denied.auth,
            Reason::Command => &mut denied.command,
            Reason::Key => &mut denied.key,
            Reason::Channel => &mut denied.channel,
            Reason::Database => &mut denied.database,
        } += 1;

        let now = now_ms();
        let session = self.sessions.get(&id);
        let client = session.map_or(String::new(), |s| self.describe(id, s, now));
        self.denials.add(Entry {
            id: 0,
            count: 1,
            reason: denial.reason,
            origin,
            object: shortened(&denial.object),
            user: shortened(user),
            client: client.trim_end().into(),
            created: now,
            updated: now,
        });
    }

    /// `ACL LOG [count|RESET]`
    pub(super) fn denials_command(&mut self, args: &[String]) -> Reply {
        match args {
            [] => self.denials.reply(10),
            [word] if word.eq_ignore_ascii_case("RESET") => {
                self.denials.clear();
                Reply::ok()
            }
            [count] => match count.parse::<i64>() {
                Ok(count) => self.denials.reply(usize::try_from(count).unwrap_or(0)),
                Err(_) => Reply::Error("ERR value is not an integer or out of range".into()),
            },
            _ => Reply::Error("ERR syntax error".into()),
        }
    }
}
