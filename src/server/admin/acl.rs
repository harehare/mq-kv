//! `ACL`.

use super::{ClientId, Store, bulk, error, subcommand, text};
use crate::acl::Acl;
use crate::command::table;
use crate::db::Bytes;
use crate::resp::Reply;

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
                Ok(()) => {
                    self.drop_revoked();
                    Reply::ok()
                }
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

        for (&id, session) in &self.sessions {
            if session.user.as_ref().is_some_and(|u| names.contains(u)) {
                self.doomed.push(id);
            }
        }

        Reply::count(removed)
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

                // As at startup, so that a file without `default` does not
                // leave the server open.
                if let Some(password) = &self.config.password {
                    self.acl.set_default_password(password);
                }

                self.drop_revoked();
                Reply::ok()
            }
            Err(e) => error(format!("ERR {e}")),
        }
    }
}

impl Store {
    /// Drops those still being sent what their user may no longer ask for:
    /// unlike a command, that is not checked again.
    fn drop_revoked(&mut self) {
        for (&id, session) in &self.sessions {
            let user = session.user.as_deref().unwrap_or_default();
            let held = &session.subscriptions;
            let receiving = [
                ("SUBSCRIBE", !held.channels.is_empty(), Some(&held.channels)),
                (
                    "PSUBSCRIBE",
                    !held.patterns.is_empty(),
                    Some(&held.patterns),
                ),
                ("SSUBSCRIBE", !held.shards.is_empty(), Some(&held.shards)),
                ("MONITOR", self.pubsub.is_monitor(id), None),
                ("SYNC", self.replicas.contains_key(&id), None),
            ];
            let revoked = receiving.into_iter().any(|(name, active, channels)| {
                let Some(spec) = table::lookup(name.as_bytes()).filter(|_| active) else {
                    return false;
                };
                let mut args = vec![name.as_bytes().to_vec()];
                args.extend(channels.into_iter().flatten().cloned());
                self.acl.check(user, spec, &args).is_err()
            });

            if revoked {
                self.doomed.push(id);
            }
        }
    }
}

fn no_acl_file() -> Reply {
    error("ERR This instance is not configured to use an ACL file")
}
