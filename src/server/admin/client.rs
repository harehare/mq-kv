//! `CLIENT`.

use super::filter::Filter;
use super::{ClientId, Store, bulk, error, subcommand, text};
use crate::command::parse_int;
use crate::db::{Bytes, now_ms};
use crate::resp::Reply;
use crate::server::Session;
use crate::server::session::Replies;
use mio::Token;

impl Store {
    pub(in crate::server) fn describe(&self, id: ClientId, session: &Session, now: u64) -> String {
        format!(
            "id={} addr={} laddr={} name={} user={} db={} age={} idle={} sub={} psub={} cmd={}{}\n",
            id.number(),
            session.addr,
            session.local,
            session.name,
            session.user.as_deref().unwrap_or("(none)"),
            session.db,
            now.saturating_sub(session.created) / 1000,
            now.saturating_sub(session.active) / 1000,
            session.subscriptions.channels.len(),
            session.subscriptions.patterns.len(),
            session.last_command.to_lowercase(),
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
            (b"LIST", rest) => match Filter::parse(self, rest, false) {
                Ok(filter) => {
                    let ids = self.matching(id, &filter, now);
                    let found = ids
                        .iter()
                        .filter_map(|id| Some((*id, self.sessions.get(id)?)));
                    let lines = found.map(|(id, session)| self.describe(id, session, now));
                    bulk(lines.collect::<String>())
                }
                Err(refused) => refused,
            },
            (b"REPLY", [how]) => self.set_replies(id, how),
            // No client is closed to save memory.
            (b"NO-EVICT", [switch])
                if switch.eq_ignore_ascii_case(b"ON") || switch.eq_ignore_ascii_case(b"OFF") =>
            {
                Reply::ok()
            }
            (b"NO-TOUCH", [switch]) if switch.eq_ignore_ascii_case(b"ON") => {
                self.unseen.insert(id);
                Reply::ok()
            }
            (b"NO-TOUCH", [switch]) if switch.eq_ignore_ascii_case(b"OFF") => {
                self.unseen.remove(&id);
                Reply::ok()
            }
            (b"UNBLOCK", [target, how @ ..]) if how.len() <= 1 => {
                self.unblock_command(target, how.first())
            }
            (b"TRACKING", rest) => self.track(id, rest),
            (b"TRACKINGINFO", []) => self.tracking_info(id),
            (b"CACHING", [answer]) => self.set_caching(id, answer),
            (b"GETREDIR", []) => self.redirection(id),
            (b"PAUSE", rest) => self.pause(rest),
            (b"UNPAUSE", []) => self.unpause(),
            // The old form, with which clients can close their own connection.
            (b"KILL", [addr]) => {
                let ids = self.matching(id, &Filter::by_addr(addr), now);
                let found = !ids.is_empty();
                self.doomed.extend(ids);

                if !found {
                    error("ERR No such client")
                } else {
                    Reply::ok()
                }
            }
            (b"KILL", rest @ [_, ..]) => match Filter::parse(self, rest, true) {
                Ok(filter) => {
                    let ids = self.matching(id, &filter, now);
                    let killed = Reply::count(ids.len() as u64);
                    self.doomed.extend(ids);
                    killed
                }
                Err(refused) => refused,
            },
            _ => error("ERR unsupported CLIENT subcommand"),
        }
    }

    /// The client that `CLIENT ID` gave this number, if it is there.
    pub(in crate::server) fn numbered(&self, number: &[u8]) -> Result<Option<ClientId>, Reply> {
        let number = parse_int(number).map_err(|e| error(e.message()))?;
        let id = usize::try_from(number)
            .ok()
            .map(|n| ClientId::from(Token(n)));
        Ok(id.filter(|id| self.sessions.contains_key(id)))
    }

    /// `CLIENT REPLY ON|OFF|SKIP`
    fn set_replies(&mut self, id: ClientId, how: &[u8]) -> Reply {
        let Some(session) = self.sessions.get_mut(&id) else {
            return error("ERR no session");
        };

        session.replies = match how.to_ascii_uppercase().as_slice() {
            b"ON" => Replies::On,
            b"OFF" => Replies::Off,
            b"SKIP" if session.replies == Replies::Off => Replies::Off,
            b"SKIP" => Replies::Skipping,
            _ => return error("ERR syntax error"),
        };
        Reply::ok()
    }

    /// Whether the reply to the command just run is left out.
    pub(in crate::server) fn is_silent(&mut self, id: ClientId) -> bool {
        let Some(session) = self.sessions.get_mut(&id) else {
            return false;
        };
        let now = session.replies;

        session.replies = match now {
            Replies::Skipping => Replies::SkipNext,
            Replies::SkipNext => Replies::On,
            other => other,
        };
        now != Replies::On
    }

    /// `CLIENT UNBLOCK id [TIMEOUT|ERROR]`
    fn unblock_command(&mut self, target: &[u8], how: Option<&Bytes>) -> Reply {
        let fail = match how {
            None => false,
            Some(how) if how.eq_ignore_ascii_case(b"TIMEOUT") => false,
            Some(how) if how.eq_ignore_ascii_case(b"ERROR") => true,
            Some(_) => return error("ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR"),
        };
        let id = match self.numbered(target) {
            Ok(id) => id,
            Err(refused) => return refused,
        };
        let Some((id, blocked)) = id.and_then(|id| Some((id, self.unblock(id)?))) else {
            return Reply::Int(0);
        };

        let reply = if fail {
            error("UNBLOCKED client unblocked via CLIENT UNBLOCK")
        } else {
            self.timed_out(id, blocked)
        };
        self.blocking.replies.push((id, reply));
        Reply::Int(1)
    }
}
