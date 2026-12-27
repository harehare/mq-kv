//! Which connections `CLIENT LIST` and `CLIENT KILL` are about.

use std::collections::BTreeSet;

use super::{ClientId, Store, error};
use crate::command::parse_int;
use crate::db::{Bytes, DbIndex};
use crate::resp::Reply;
use crate::server::Session;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Normal,
    Replica,
    Subscriber,
    /// Its connection is not one of a client here, so nothing is of this kind.
    Primary,
}

enum Test {
    Ids(BTreeSet<i64>),
    Addr(Bytes),
    /// The server's end.
    Local(Bytes),
    /// The client's end, without the port.
    Ip(Bytes),
    User(Bytes),
    Name(Bytes),
    Library(Bytes),
    LibraryVersion(Bytes),
    /// It has all of these.
    Flags(Bytes),
    /// It can be sent elsewhere, if that is asked for.
    Redirects(bool),
    Kind(Kind),
    Db(DbIndex),
    /// Connected for at least this many milliseconds.
    Age(u64),
    /// Quiet for at least this many milliseconds.
    Idle(u64),
}

/// Every flag that Valkey has, also those that no client here ever has.
const FLAGS: &[u8] = b"OSMPxbtRBdcuAUreThIiEHN";

/// All of these must hold.
pub(super) struct Filter {
    tests: Vec<(Test, bool)>,
    /// Not the client that asks.
    pub skip_me: bool,
}

/// A number of seconds above 0, in milliseconds.
fn seconds(what: &str, value: &[u8]) -> Result<u64, Reply> {
    let n = parse_int(value)
        .map_err(|_| error(format!("ERR {what} is not an integer or out of range")))?;

    match u64::try_from(n) {
        Ok(n) if n > 0 => Ok(n.saturating_mul(1000)),
        _ => Err(error(format!("ERR {what} should be greater than 0"))),
    }
}

fn unknown(what: &str, given: &[u8]) -> Reply {
    let given = String::from_utf8_lossy(given);
    error(format!(
        "ERR Unknown {what} found in the provided filter: {given}"
    ))
}

impl Kind {
    fn parse(name: &[u8]) -> Result<Self, Reply> {
        match name.to_ascii_uppercase().as_slice() {
            b"NORMAL" => Ok(Self::Normal),
            b"PRIMARY" | b"MASTER" => Ok(Self::Primary),
            b"REPLICA" | b"SLAVE" => Ok(Self::Replica),
            b"PUBSUB" => Ok(Self::Subscriber),
            _ => {
                let name = String::from_utf8_lossy(name);
                Err(error(format!("ERR Unknown client type '{name}'")))
            }
        }
    }
}

impl Filter {
    pub fn by_addr(addr: &[u8]) -> Self {
        Self {
            tests: vec![(Test::Addr(addr.to_vec()), true)],
            skip_me: false,
        }
    }

    pub fn parse(store: &Store, mut args: &[Bytes], skip_me: bool) -> Result<Self, Reply> {
        let mut filter = Self {
            tests: Vec::new(),
            skip_me,
        };

        while let [word, rest @ ..] = args {
            let word = word.to_ascii_uppercase();
            let (name, wanted) = match word.strip_prefix(b"NOT-") {
                Some(name) => (name, false),
                None => (word.as_slice(), true),
            };

            // The only one that takes several values.
            if name == b"ID" {
                let ids: Vec<i64> = rest.iter().map_while(|id| parse_int(id).ok()).collect();

                if ids.is_empty() {
                    return Err(error("ERR syntax error"));
                }

                if ids.iter().any(|&id| id < 1) {
                    return Err(error("ERR client-id should be greater than 0"));
                }

                args = &rest[ids.len()..];
                let test = Test::Ids(ids.into_iter().collect());
                filter.tests.push((test, wanted));
                continue;
            }

            let [value, rest @ ..] = rest else {
                return Err(error("ERR syntax error"));
            };
            args = rest;

            let test = match name {
                b"ADDR" => Test::Addr(value.clone()),
                b"LADDR" => Test::Local(value.clone()),
                b"NAME" => Test::Name(value.clone()),
                b"IP" => Test::Ip(value.clone()),
                b"LIB-NAME" => Test::Library(value.clone()),
                b"LIB-VER" => Test::LibraryVersion(value.clone()),
                b"FLAGS" => {
                    if !value.iter().all(|flag| FLAGS.contains(flag)) {
                        return Err(unknown("flags", value));
                    }

                    Test::Flags(value.clone())
                }
                b"CAPA" => {
                    if !value.iter().all(|&capability| capability == b'r') {
                        return Err(unknown("capa", value));
                    }

                    Test::Redirects(!value.is_empty())
                }
                b"TYPE" => Test::Kind(Kind::parse(value)?),
                b"USER" => {
                    let user = String::from_utf8_lossy(value);

                    if store.acl.user(&user).is_none() {
                        return Err(error(format!("ERR No such user '{user}'")));
                    }

                    Test::User(value.clone())
                }
                b"DB" => Test::Db(
                    DbIndex::parse(value)
                        .ok_or_else(|| error("ERR DB number should be between 0 and 15"))?,
                ),
                b"MAXAGE" if wanted => Test::Age(seconds("maxage", value)?),
                b"IDLE" if wanted => Test::Idle(seconds("idle", value)?),
                b"SKIPME" if wanted && value.eq_ignore_ascii_case(b"YES") => {
                    filter.skip_me = true;
                    continue;
                }
                b"SKIPME" if wanted && value.eq_ignore_ascii_case(b"NO") => {
                    filter.skip_me = false;
                    continue;
                }
                _ => return Err(error("ERR syntax error")),
            };
            filter.tests.push((test, wanted));
        }

        Ok(filter)
    }
}

impl Store {
    fn kind(&self, id: ClientId, session: &Session) -> Kind {
        if self.replicas.contains_key(&id) {
            Kind::Replica
        } else if session.subscriptions.count() + session.subscriptions.shards.len() > 0 {
            Kind::Subscriber
        } else {
            Kind::Normal
        }
    }

    fn passes(&self, id: ClientId, session: &Session, test: &Test, now: u64) -> bool {
        match test {
            Test::Ids(ids) => i64::try_from(id.number()).is_ok_and(|id| ids.contains(&id)),
            Test::Addr(addr) => session.addr.as_bytes() == addr,
            Test::Local(addr) => session.local.as_bytes() == addr,
            Test::Ip(ip) => {
                let host = session.addr.rsplit_once(':').map_or("", |(host, _)| host);
                host.trim_matches(['[', ']']).as_bytes() == ip
            }
            Test::Library(name) => session.library.as_bytes() == name,
            Test::LibraryVersion(version) => session.library_version.as_bytes() == version,
            Test::Flags(wanted) => {
                let flags = self.flags(id, session);
                wanted.iter().all(|flag| flags.as_bytes().contains(flag))
            }
            Test::Redirects(wanted) => !wanted || session.redirects,
            Test::Name(name) => session.name.as_bytes() == name,
            Test::User(user) => session.user.as_ref().is_some_and(|u| u.as_bytes() == user),
            Test::Kind(kind) => self.kind(id, session) == *kind,
            Test::Db(db) => session.db == *db,
            Test::Age(least) => now.saturating_sub(session.created) >= *least,
            Test::Idle(least) => now.saturating_sub(session.active) >= *least,
        }
    }

    /// The connections that `filter`, given by the client `me`, lets through, in
    /// the order they were made.
    pub(super) fn matching(&self, me: ClientId, filter: &Filter, now: u64) -> Vec<ClientId> {
        let mut ids: Vec<ClientId> = self
            .sessions
            .iter()
            .filter(|(id, _)| !(filter.skip_me && **id == me))
            .filter(|(id, session)| {
                let mut tests = filter.tests.iter();
                tests.all(|(test, wanted)| self.passes(**id, session, test, now) == *wanted)
            })
            .map(|(id, _)| *id)
            .collect();
        ids.sort();
        ids
    }
}
