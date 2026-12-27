//! Users, their passwords, and which commands and keys each may use.

use crate::command::sort;
use crate::command::table::Command;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use aws_lc_rs::digest::{SHA256, digest};

use crate::command::table::{self, Category, Channels, Spec};
use crate::glob::matches;

#[derive(Debug, Clone, PartialEq)]
enum Target {
    All,
    Category(Category),
    Dangerous,
    Command(&'static str),
}

/// An account: whether it may log in, its passwords and what it may do.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct User {
    /// Whether the user may authenticate.
    pub enabled: bool,
    nopass: bool,
    passwords: BTreeSet<String>,
    /// Applied in order; the last that matches decides.
    rules: Vec<(bool, Target)>,
    keys: Vec<String>,
    /// Pub/Sub channels, as glob patterns.
    channels: Vec<String>,
}

fn hash(password: &[u8]) -> String {
    digest(&SHA256, password)
        .as_ref()
        .iter()
        .fold(String::new(), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

/// Comparison whose time does not depend on where the inputs differ.
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}

fn target(name: &str) -> Option<Target> {
    Some(match name.to_ascii_lowercase().as_str() {
        "@all" => Target::All,
        "@read" => Target::Category(Category::Read),
        "@write" => Target::Category(Category::Write),
        "@admin" => Target::Category(Category::Admin),
        "@pubsub" => Target::Category(Category::PubSub),
        "@connection" => Target::Category(Category::Connection),
        "@dangerous" => Target::Dangerous,
        other => Target::Command(table::lookup(other.as_bytes())?.name),
    })
}

impl User {
    fn apply(&mut self, rule: &str) -> Result<(), String> {
        let invalid = || format!("ERR Error in ACL SETUSER modifier '{rule}'");

        match rule {
            "on" => self.enabled = true,
            "off" => self.enabled = false,
            "nopass" => {
                self.nopass = true;
                self.passwords.clear();
            }
            "resetpass" => {
                self.nopass = false;
                self.passwords.clear();
            }
            "allkeys" => self.keys = vec!["*".into()],
            "resetkeys" => self.keys.clear(),
            "allchannels" => self.channels = vec!["*".into()],
            "resetchannels" => self.channels.clear(),
            "allcommands" => self.rules = vec![(true, Target::All)],
            "nocommands" => self.rules.clear(),
            "reset" => *self = Self::default(),
            _ => {
                let (kind, rest) = rule.split_at_checked(1).ok_or_else(invalid)?;

                match kind {
                    ">" => {
                        self.nopass = false;
                        self.passwords.insert(hash(rest.as_bytes()));
                    }
                    "<" => {
                        self.passwords.remove(&hash(rest.as_bytes()));
                    }
                    "#" => {
                        if rest.len() != 64 || !rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                            return Err(invalid());
                        }

                        self.nopass = false;
                        self.passwords.insert(rest.to_ascii_lowercase());
                    }
                    "~" => {
                        if rest == "*" {
                            self.keys.clear();
                        }

                        self.keys.push(rest.into());
                    }
                    "&" => {
                        if rest == "*" {
                            self.channels.clear();
                        }

                        self.channels.push(rest.into());
                    }
                    "+" | "-" => {
                        let target = target(rest).ok_or_else(invalid)?;

                        if target == Target::All {
                            self.rules.clear();
                        }

                        self.rules.retain(|(_, t)| *t != target);
                        self.rules.push((kind == "+", target));
                    }
                    _ => return Err(invalid()),
                }
            }
        }

        Ok(())
    }

    fn allows_command(&self, spec: &Spec) -> bool {
        if spec.category == Category::Connection {
            return true;
        }

        self.rules
            .iter()
            .rev()
            .find(|(_, target)| match target {
                Target::All => true,
                Target::Category(c) => *c == spec.category,
                Target::Dangerous => spec.dangerous,
                Target::Command(name) => *name == spec.name,
            })
            .is_some_and(|&(allow, _)| allow)
    }

    fn allows_key(&self, key: &[u8]) -> bool {
        self.keys.iter().any(|p| matches(p.as_bytes(), key))
    }

    fn allows_every_key(&self) -> bool {
        self.keys.iter().any(|p| p == "*")
    }

    fn allows_channels(&self, spec: &Spec, args: &[Vec<u8>]) -> bool {
        let names = args.get(1..).unwrap_or_default();
        let covered = |name: &[u8]| self.channels.iter().any(|p| matches(p.as_bytes(), name));

        match spec.channels {
            Channels::None => true,
            Channels::First => names.first().is_none_or(|n| covered(n)),
            Channels::All => names.iter().all(|n| covered(n)),
            // A pattern could reach anywhere, so it must be granted as written.
            Channels::Patterns => names.iter().all(|n| {
                self.channels
                    .iter()
                    .any(|p| p == "*" || p.as_bytes() == n.as_slice())
            }),
        }
    }

    /// The rules that recreate this user.
    pub fn describe(&self) -> Vec<String> {
        let mut out = vec![if self.enabled { "on" } else { "off" }.to_string()];

        if self.nopass {
            out.push("nopass".into());
        }

        out.extend(self.passwords.iter().map(|p| format!("#{p}")));
        out.extend(self.keys.iter().map(|k| format!("~{k}")));
        out.extend(self.channels.iter().map(|c| format!("&{c}")));
        out.extend(self.rules.iter().map(|(allow, target)| {
            let sign = if *allow { '+' } else { '-' };

            let name = match target {
                Target::All => "@all".into(),
                Target::Category(c) => format!("@{c:?}").to_lowercase(),
                Target::Dangerous => "@dangerous".into(),
                Target::Command(name) => name.to_lowercase(),
            };

            format!("{sign}{name}")
        }));
        out
    }
}

/// All the users of a server.
pub struct Acl {
    users: BTreeMap<String, User>,
}

impl Default for Acl {
    fn default() -> Self {
        let user = User {
            enabled: true,
            nopass: true,
            rules: vec![(true, Target::All)],
            keys: vec!["*".into()],
            channels: vec!["*".into()],
            ..User::default()
        };
        Self {
            users: BTreeMap::from([("default".into(), user)]),
        }
    }
}

impl Acl {
    /// The rules of `name` alone, to check commands with elsewhere.
    pub fn only(&self, name: &str) -> Self {
        let user = self.users.get_key_value(name);
        Self {
            users: user
                .map(|(n, u)| (n.clone(), u.clone()))
                .into_iter()
                .collect(),
        }
    }

    /// Applies every rule, or none if one is invalid.
    pub fn set_user(&mut self, name: &str, rules: &[String]) -> Result<(), String> {
        if name.is_empty() || name.contains(char::is_whitespace) {
            return Err("ERR Usernames can't be empty or contain spaces".into());
        }

        let mut user = self.users.get(name).cloned().unwrap_or_default();

        for rule in rules {
            user.apply(rule)?;
        }

        self.users.insert(name.into(), user);
        Ok(())
    }

    /// Sets `requirepass`: the password of the default user, or none when empty.
    pub fn set_default_password(&mut self, password: &str) {
        let rules = if password.is_empty() {
            vec!["nopass".to_string()]
        } else {
            vec!["resetpass".to_string(), format!(">{password}")]
        };

        // Neither rule can fail.
        let _ = self.set_user("default", &rules);
    }

    /// Deletes a user; false if there was none.
    pub fn remove(&mut self, name: &str) -> bool {
        name != "default" && self.users.remove(name).is_some()
    }

    /// The user called `name`.
    pub fn user(&self, name: &str) -> Option<&User> {
        self.users.get(name)
    }

    /// Every user name.
    pub fn names(&self) -> impl Iterator<Item = &String> {
        self.users.keys()
    }

    /// The user a new connection is, without authenticating.
    pub fn anonymous(&self) -> Option<&'static str> {
        let user = self.users.get("default")?;
        (user.enabled && user.nopass).then_some("default")
    }

    /// Whether `password` lets `name` in.
    pub fn authenticate(&self, name: &str, password: &[u8]) -> bool {
        let Some(user) = self.users.get(name).filter(|u| u.enabled) else {
            return false;
        };

        let given = hash(password);
        user.nopass || user.passwords.iter().any(|p| same(p, &given))
    }

    /// Whether `name` may run `args`, or the error to reply with.
    pub fn check(&self, name: &str, spec: &Spec, args: &[Vec<u8>]) -> Result<(), String> {
        let Some(user) = self.users.get(name).filter(|u| u.enabled) else {
            return Err("NOAUTH Authentication required.".into());
        };

        if !user.allows_command(spec) {
            return Err(format!(
                "NOPERM User {name} has no permissions to run the '{}' command",
                spec.name.to_lowercase()
            ));
        }

        // Its patterns name keys that cannot be told before it runs.
        let sorts = matches!(spec.command, Command::Sort(_));

        if sorts && !user.allows_every_key() && sort_reaches_further(args) {
            return Err("NOPERM BY and GET of SORT need access to all keys".into());
        }

        if !spec.keys(args).all(|k| user.allows_key(k)) {
            return Err("NOPERM No permissions to access a key".into());
        }

        if !user.allows_channels(spec, args) {
            return Err("NOPERM No permissions to access a channel".into());
        }

        Ok(())
    }

    /// Whether a user may use the key `key`.
    pub fn allows_key(&self, name: &str, key: &[u8]) -> bool {
        self.users.get(name).is_some_and(|u| u.allows_key(key))
    }

    /// One `user NAME RULE...` line per user.
    pub fn to_file(&self) -> String {
        self.users
            .iter()
            .map(|(name, user)| format!("user {name} {}\n", user.describe().join(" ")))
            .collect()
    }

    /// Reads what `to_file` wrote.
    pub fn from_file(text: &str) -> Result<Self, String> {
        let mut acl = Self::default();

        for (number, line) in text.lines().enumerate() {
            let mut words = line.split_whitespace();

            match words.next() {
                None => {}
                Some(w) if w.starts_with('#') => {}
                Some("user") => {
                    let name = words.next().unwrap_or_default();
                    let mut rules = vec!["reset".to_string()];
                    rules.extend(words.map(String::from));
                    acl.set_user(name, &rules)
                        .map_err(|e| format!("ACL file line {}: {e}", number + 1))?;
                }
                Some(_) => return Err(format!("ACL file line {}: expected 'user'", number + 1)),
            }
        }

        Ok(acl)
    }
}

/// Whether a `SORT` asks for more than the keys it names.
fn sort_reaches_further(args: &[Vec<u8>]) -> bool {
    let options = args.get(2..).map(sort::Options::parse);
    // One that does not parse does not run.
    options.is_some_and(|o| o.is_ok_and(|o| o.reads_other_keys()))
}
