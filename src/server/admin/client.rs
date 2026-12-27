//! `CLIENT`.

use super::{ClientId, Store, bulk, error, subcommand, text};
use crate::db::{Bytes, now_ms};
use crate::resp::Reply;
use crate::server::Session;

impl Store {
    fn describe(&self, id: ClientId, session: &Session, now: u64) -> String {
        format!(
            "id={} addr={} name={} user={} db={} age={} idle={} sub={} psub={} cmd={}{}\n",
            id.number(),
            session.addr,
            session.name,
            session.user.as_deref().unwrap_or("(none)"),
            session.db,
            now.saturating_sub(session.created) / 1000,
            now.saturating_sub(session.active) / 1000,
            session.subscriptions.channels.len(),
            session.subscriptions.patterns.len(),
            session.last_command,
            if self.replicas.contains_key(&id) {
                " flags=S"
            } else {
                ""
            },
        )
    }

    /// `CLIENT`
    pub(super) fn client(&mut self, id: ClientId, args: &[Bytes]) -> Reply {
        let now = now_ms();
        let (sub, rest) = subcommand(args);

        match (sub.as_slice(), rest) {
            (b"ID", []) => Reply::count(id.number()),
            (b"GETNAME", []) => match self.sessions.get(&id) {
                Some(s) if !s.name.is_empty() => bulk(&s.name),
                _ => Reply::Null,
            },
            (b"SETNAME", [name]) => {
                if name.iter().any(|b| !b.is_ascii_graphic()) {
                    return error("ERR Client names cannot contain spaces or newlines");
                }

                if let Some(s) = self.sessions.get_mut(&id) {
                    s.name = text(name);
                }

                Reply::ok()
            }
            (b"SETINFO", [_, _]) => Reply::ok(),
            (b"INFO", []) => bulk(
                self.sessions
                    .get(&id)
                    .map_or(String::new(), |s| self.describe(id, s, now)),
            ),
            (b"LIST", []) => {
                let mut sessions: Vec<_> = self.sessions.iter().collect();
                sessions.sort_by_key(|(id, _)| **id);
                let lines = sessions.into_iter();
                bulk(
                    lines
                        .map(|(&id, s)| self.describe(id, s, now))
                        .collect::<String>(),
                )
            }
            (b"PAUSE", rest) => self.pause(rest),
            (b"UNPAUSE", []) => self.unpause(),
            (b"KILL", [filter, value]) => self.kill(filter, &text(value)),
            _ => error("ERR unsupported CLIENT subcommand"),
        }
    }

    /// `CLIENT KILL ID n` or `CLIENT KILL ADDR host:port`
    fn kill(&mut self, filter: &[u8], value: &str) -> Reply {
        let by_id = filter.eq_ignore_ascii_case(b"ID");

        if !by_id && !filter.eq_ignore_ascii_case(b"ADDR") {
            return error("ERR CLIENT KILL takes ID or ADDR");
        }

        let mut killed = 0;

        for (id, session) in &self.sessions {
            let hit = if by_id {
                id.number().to_string() == value
            } else {
                session.addr == value
            };

            if hit {
                self.doomed.push(*id);
                killed += 1;
            }
        }

        Reply::Int(killed)
    }
}
