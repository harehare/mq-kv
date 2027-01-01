//! `CLIENT`.

use super::filter::Filter;
use super::{ClientId, Store, bulk, error, subcommand, text};
use crate::command::parse_int;
use crate::db::{Bytes, now_ms};
use crate::resp::Protocol;
use crate::resp::Reply;
use crate::server::Session;
use crate::server::session::Replies;
use mio::Token;

/// The longest name of a client or its library: each is kept for as long as the
/// connection is open.
const MAX_NAME: usize = 1024;

/// Whether `name` fits in a line of `CLIENT LIST`.
fn can_be_shown(name: &[u8]) -> bool {
    name.iter().all(u8::is_ascii_graphic)
}

impl Store {
    /// What state a connection is in, a letter each, as Valkey has them.
    pub(super) fn flags(&self, id: ClientId, session: &Session) -> String {
        let mut flags = String::new();
        let mut add = |holds: bool, letters: &str| {
            if holds {
                flags += letters;
            }
        };

        add(self.pubsub.is_monitor(id), "O");
        add(self.replicas.contains_key(&id), "S");
        add(self.is_subscribed(id), "P");
        add(session.transaction.is_some(), "x");
        add(session.blocked.is_some(), "b");
        add(true, self.tracking.flags(id));
        add(session.watch.changed, "d");
        add(session.quit, "c");
        add(session.spared, "e");
        add(self.unseen.contains(&id), "T");
        add(self.importing.contains(&id), "I");

        if flags.is_empty() {
            flags.push('N');
        }

        flags
    }

    pub(in crate::server) fn describe(&self, id: ClientId, session: &Session, now: u64) -> String {
        // -1 tells that there is no transaction, not that it is empty.
        let queued = session
            .transaction
            .as_ref()
            .map_or(-1, |t| i64::try_from(t.queued.len()).unwrap_or(i64::MAX));
        let command = session.last_command.to_lowercase();
        let command = match session.last_subcommand {
            Some(sub) => format!("{command}|{}", sub.to_lowercase()),
            None => command,
        };
        let queued_memory = session.transaction.as_ref().map_or(0, |t| t.bytes());
        let redirect = match self.redirection(id) {
            Reply::Int(to) => to,
            _ => -1,
        };
        format!(
            "id={} addr={} laddr={} name={} age={} idle={} flags={} capa={} db={} sub={} psub={} \
             ssub={} multi={queued} watch={} multi-mem={queued_memory} omem={} tot-mem={} cmd={command} \
             user={} redir={redirect} resp={} \
             lib-name={} lib-ver={}\n",
            id.number(),
            session.addr,
            session.local,
            session.name,
            now.saturating_sub(session.created) / 1000,
            now.saturating_sub(session.active) / 1000,
            self.flags(id, session),
            if session.redirects { "r" } else { "" },
            session.db,
            session.subscriptions.channels.len(),
            session.subscriptions.patterns.len(),
            session.subscriptions.shards.len(),
            session.watch.keys.len(),
            session.output_memory,
            session.memory,
            session.user.as_deref().unwrap_or("(none)"),
            match session.protocol {
                Protocol::Resp2 => 2,
                Protocol::Resp3 => 3,
            },
            session.library,
            session.library_version,
        )
    }

    /// `CLIENT SETINFO LIB-NAME|LIB-VER value`
    fn set_info(&mut self, id: ClientId, what: &[u8], value: &[u8]) -> Reply {
        let name = text(&what.to_ascii_uppercase());

        if !matches!(name.as_str(), "LIB-NAME" | "LIB-VER") {
            return error(format!("ERR Unrecognized option '{}'", text(what)));
        }

        if !can_be_shown(value) {
            return error(format!(
                "ERR {name} cannot contain spaces, newlines or special characters."
            ));
        }

        if value.len() > MAX_NAME {
            return error(format!("ERR {name} is too long"));
        }

        if let Some(session) = self.sessions.get_mut(&id) {
            let field = if name == "LIB-NAME" {
                &mut session.library
            } else {
                &mut session.library_version
            };
            *field = text(value);
        }

        Reply::ok()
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
                if !can_be_shown(name) {
                    return error("ERR Client names cannot contain spaces or newlines");
                }

                if name.len() > MAX_NAME {
                    return error("ERR Client name is too long");
                }

                if let Some(s) = self.sessions.get_mut(&id) {
                    s.name = text(name);
                }

                Reply::ok()
            }
            (b"SETINFO", [what, value]) => self.set_info(id, what, value),
            // What is not known is let pass, as clients name what may come.
            (b"CAPA", names @ [_, ..]) => {
                if let Some(session) = self.sessions.get_mut(&id) {
                    session.redirects |= names.iter().any(|n| n.eq_ignore_ascii_case(b"REDIRECT"));
                }

                Reply::ok()
            }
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
            (b"NO-EVICT", [switch])
                if switch.eq_ignore_ascii_case(b"ON") || switch.eq_ignore_ascii_case(b"OFF") =>
            {
                if let Some(session) = self.sessions.get_mut(&id) {
                    session.spared = switch.eq_ignore_ascii_case(b"ON");
                }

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
            (b"IMPORT-SOURCE", [switch]) if switch.eq_ignore_ascii_case(b"OFF") => {
                self.importing.remove(&id);
                Reply::ok()
            }
            (b"IMPORT-SOURCE", [_]) if !self.config.import_mode => {
                error("ERR Server is not in import mode")
            }
            (b"IMPORT-SOURCE", [switch]) if switch.eq_ignore_ascii_case(b"ON") => {
                self.importing.insert(id);
                Reply::ok()
            }
            (b"IMPORT-SOURCE", [_]) => error("ERR syntax error"),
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
        // A query is at work, not waiting for something.
        let id = id.filter(|&id| !self.is_querying(id));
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
