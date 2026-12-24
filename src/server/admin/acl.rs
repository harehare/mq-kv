//! `ACL`.

use super::{ClientId, Store, bulk, error, subcommand, text};
use crate::acl::Acl;
use crate::db::Bytes;
use crate::resp::Reply;
use crate::server::Close;

impl Store {
    /// `ACL`
    pub(super) fn acl_command(&mut self, id: ClientId, args: &[Bytes]) -> Reply {
        let (sub, rest) = subcommand(args);
        let rest: Vec<String> = rest.iter().map(|a| text(a)).collect();

        match (sub.as_slice(), rest.as_slice()) {
            (b"WHOAMI", []) => bulk(
                self.sessions
                    .get(&id)
                    .and_then(|s| s.user.as_deref())
                    .unwrap_or("default"),
            ),
            (b"USERS", []) => Reply::Array(self.acl.names().map(bulk).collect()),
            (b"LIST", []) => Reply::Array(self.acl.to_file().lines().map(bulk).collect()),
            (b"CAT", []) => Reply::Array(
                [
                    "read",
                    "write",
                    "admin",
                    "pubsub",
                    "connection",
                    "dangerous",
                ]
                .map(bulk)
                .into(),
            ),
            (b"GETUSER", [name]) => match self.acl.user(name) {
                Some(user) => Reply::Array(user.describe().into_iter().map(bulk).collect()),
                None => Reply::NullArray,
            },
            (b"SETUSER", [name, rules @ ..]) => match self.acl.set_user(name, rules) {
                Ok(()) => Reply::ok(),
                Err(e) => error(e),
            },
            (b"DELUSER", names) if !names.is_empty() => self.delete_users(names),
            (b"SAVE", []) => self.save_acl(),
            (b"LOAD", []) => self.load_acl(),
            _ => error("ERR unknown ACL subcommand or wrong number of arguments"),
        }
    }

    fn delete_users(&mut self, names: &[String]) -> Reply {
        if names.iter().any(|n| n == "default") {
            return error("ERR The 'default' user cannot be removed");
        }

        let removed = names.iter().filter(|n| self.acl.remove(n)).count();

        for session in self.sessions.values_mut() {
            if session.user.as_ref().is_some_and(|u| names.contains(u)) {
                session.close = Some(Close::Now);
            }
        }

        Reply::Int(removed as i64)
    }

    fn save_acl(&self) -> Reply {
        let Some(path) = &self.config.acl_file else {
            return no_acl_file();
        };

        match crate::backup::write_private(path, self.acl.to_file().as_bytes()) {
            Ok(()) => Reply::ok(),
            Err(e) => error(format!("ERR {e}")),
        }
    }

    fn load_acl(&mut self) -> Reply {
        let Some(path) = &self.config.acl_file else {
            return no_acl_file();
        };

        let loaded = std::fs::read_to_string(path)
            .map_err(|e| e.to_string())
            .and_then(|text| Acl::from_file(&text));

        match loaded {
            Ok(acl) => {
                self.acl = acl;
                Reply::ok()
            }
            Err(e) => error(format!("ERR {e}")),
        }
    }
}

fn no_acl_file() -> Reply {
    error("ERR This instance is not configured to use an ACL file")
}
