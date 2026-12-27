//! `ACL`.

use super::{ClientId, Store, bulk, error, subcommand, text};
use crate::acl::{Acl, Reason, User};
use crate::command::table::{self, GROUPS, Group};
use crate::command::wrong_arity;
use crate::db::{Bytes, DbIndex};
use crate::resp::Reply;

const HELP: [&str; 15] = [
    "ACL CAT [<category>]",
    "ACL DELUSER <username> [<username> ...]",
    "ACL DRYRUN <username> <command> [<arg> ...]",
    "ACL GENPASS [<bits>]",
    "ACL GETUSER <username>",
    "ACL LIST",
    "ACL LOAD",
    "ACL LOG [<count> | RESET]",
    "ACL SAVE",
    "ACL SETUSER <username> <rule> [<rule> ...]",
    "ACL USERS",
    "ACL WHOAMI",
    "ACL HELP",
    "Categories are written as +@<category> and -@<category>.",
    "Databases are allowed with db=<n>[,<n>...], alldbs and resetdbs.",
];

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
            (b"CAT", []) => Reply::Array(GROUPS.iter().map(|g| bulk(g.name)).collect()),
            (b"CAT", [name]) => match Group::named(name) {
                Some(group) => {
                    let names = group.commands().map(|n| bulk(n.to_lowercase()));
                    Reply::Array(names.collect())
                }
                None => error(format!("ERR Unknown category '{name}'")),
            },
            (b"HELP", []) => Reply::Array(HELP.map(bulk).into()),
            (b"GETUSER", [name]) => self.acl.user(name).map_or(Reply::Null, user_reply),
            (b"DRYRUN", [name, _, ..]) => self.try_out(name, self.db_of(id), &args[3..]),
            (b"GENPASS", bits) if bits.len() <= 1 => new_password(bits.first()),
            (b"LOG", rest) => self.denials_command(rest),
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

    /// `ACL DRYRUN user command [argument...]`
    fn try_out(&self, name: &str, at: DbIndex, args: &[Bytes]) -> Reply {
        let Some(user) = self.acl.user(name) else {
            return error(format!("ERR User '{name}' not found"));
        };

        let Some(spec) = table::classify(args) else {
            return error(format!("ERR Command '{}' not found", text(&args[0])));
        };

        if !spec.accepts(args.len()) {
            return wrong_arity(&spec);
        }

        let Err(denial) = Acl::check_rules(name, user, &spec, at, args) else {
            return Reply::ok();
        };
        // Says which, as it is not told to the user itself.
        let what = match denial.reason {
            Reason::Key => "key",
            Reason::Channel => "channel",
            Reason::Database => {
                let db = text(&denial.object);
                return bulk(format!(
                    "User {name} has no permissions to access database {db}"
                ));
            }
            Reason::Auth | Reason::Command => {
                return bulk(denial.message.trim_start_matches("NOPERM "));
            }
        };
        let object = text(&denial.object);
        bulk(format!(
            "User {name} has no permissions to access the '{object}' {what}"
        ))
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
                self.acl.check(user, spec, session.db, &args).is_err()
            });

            if revoked {
                self.doomed.push(id);
            }
        }
    }
}

/// A user as `ACL GETUSER` shows it.
fn user_reply(user: &User) -> Reply {
    let bulks = |items: Vec<String>| items.into_iter().map(bulk).collect();
    Reply::Map(vec![
        bulk("flags"),
        Reply::Set(user.flags().into_iter().map(bulk).collect()),
        bulk("passwords"),
        Reply::Array(bulks(user.passwords().cloned().collect())),
        bulk("commands"),
        bulk(user.command_rules().join(" ")),
        bulk("keys"),
        bulk(user.key_rules().join(" ")),
        bulk("channels"),
        bulk(user.channel_rules().join(" ")),
        bulk("databases"),
        bulk(user.database_rule()),
        bulk("selectors"),
        Reply::Array(Vec::new()),
    ])
}

/// `ACL GENPASS [bits]`, in hexadecimal.
fn new_password(bits: Option<&String>) -> Reply {
    const MAX_BITS: usize = 4096;
    let bits = match bits.map(|bits| bits.parse::<i64>()) {
        None => 256,
        Some(Ok(bits)) => usize::try_from(bits).unwrap_or(0),
        Some(Err(_)) => return error("ERR value is not an integer or out of range"),
    };

    if bits == 0 || bits > MAX_BITS {
        return error(format!(
            "ERR ACL GENPASS argument must be the number of bits for the output password, a \
             positive number up to {MAX_BITS}"
        ));
    }

    let digits = bits.div_ceil(4);
    let mut random = vec![0; digits.div_ceil(2)];

    if aws_lc_rs::rand::fill(&mut random).is_err() {
        return error("ERR no randomness to be had");
    }

    let mut password: String = random.iter().map(|b| format!("{b:02x}")).collect();
    password.truncate(digits);
    bulk(password)
}

fn no_acl_file() -> Reply {
    error("ERR This instance is not configured to use an ACL file")
}
