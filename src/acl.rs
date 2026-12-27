//! Users, their passwords, and which commands and keys each may use.

use crate::command::databases::reached;
use crate::command::sort;
use crate::command::table::Command;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use aws_lc_rs::digest::{SHA256, digest};

use crate::command::table::{self, Category, Channels, Group, Spec};
use crate::db::{DbIndex, DbSet};
use crate::glob::matches;

/// What someone is told who may not use a database.
pub const NO_DATABASE: &str = "NOPERM No permissions to access database";

#[derive(Debug, Clone, PartialEq)]
enum Target {
    All,
    Group(&'static Group),
    Command(&'static str),
    /// Of the command, the one subcommand.
    Subcommand(&'static str, &'static str),
}

/// What someone was refused for.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Reason {
    /// The password, or the user.
    Auth,
    /// They may not run the command.
    Command,
    /// They may not use the key.
    Key,
    /// They may not use the channel.
    Channel,
    /// They may not use the database.
    Database,
}

/// Why someone may not do something.
#[derive(Debug, Clone)]
pub struct Denial {
    /// The kind of rule.
    pub reason: Reason,
    /// The command, key, channel or database.
    pub object: Vec<u8>,
    /// What to reply, its code first.
    pub message: String,
}

/// An account: whether it may log in, its passwords and what it may do.
#[derive(Debug, Clone, PartialEq)]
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
    dbs: DbSet,
}

impl Default for User {
    fn default() -> Self {
        Self {
            enabled: false,
            nopass: false,
            passwords: BTreeSet::new(),
            rules: Vec::new(),
            keys: Vec::new(),
            channels: Vec::new(),
            // As users were before there was a rule for it, and as in Valkey.
            dbs: DbSet::ALL,
        }
    }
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

/// Reads `0,3,5`.
fn databases(list: &str) -> Result<DbSet, &'static str> {
    list.split(',')
        .map(|n| {
            let n: i64 = n.parse().map_err(|_| "Syntax error")?;
            DbIndex::new(n).ok_or("The provided database ID is out of range")
        })
        .collect()
}

fn target(name: &str) -> Result<Target, &'static str> {
    const UNKNOWN: &str = "Unknown command or category name in ACL";

    if let Some(group) = name.strip_prefix('@') {
        return if group.eq_ignore_ascii_case("all") {
            Ok(Target::All)
        } else {
            Group::named(group).map(Target::Group).ok_or(UNKNOWN)
        };
    }

    let (name, sub) = match name.split_once('|') {
        Some((name, sub)) => (name, Some(sub)),
        None => (name, None),
    };
    let spec = table::lookup(name.as_bytes()).ok_or(UNKNOWN)?;
    let Some(sub) = sub else {
        return Ok(Target::Command(spec.name));
    };

    let known = spec.command.subcommands();

    if known.is_empty() {
        return Err("Allowing first-arg of a command is not supported");
    }

    let found = known.iter().find(|k| k.eq_ignore_ascii_case(sub));
    found
        .map(|sub| Target::Subcommand(spec.name, sub))
        .ok_or(UNKNOWN)
}

impl User {
    fn apply(&mut self, rule: &str) -> Result<(), String> {
        let invalid = || format!("ERR Error in ACL SETUSER modifier '{rule}'");

        match rule.to_ascii_lowercase().as_str() {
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
            "alldbs" => self.dbs = DbSet::ALL,
            "resetdbs" => self.dbs = DbSet::NONE,
            lower if lower.starts_with("db=") => {
                self.dbs = databases(&lower[3..]).map_err(|why| format!("{}: {why}", invalid()))?;
            }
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
                    "#" | "!" => {
                        if rest.len() != 64 || !rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                            return Err(invalid());
                        }

                        let hash = rest.to_ascii_lowercase();

                        if kind == "#" {
                            self.nopass = false;
                            self.passwords.insert(hash);
                        } else {
                            self.passwords.remove(&hash);
                        }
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
                        let target = target(rest).map_err(|why| format!("{}: {why}", invalid()))?;

                        if target == Target::All {
                            self.rules.clear();
                        }

                        // What this decides, no earlier rule does.
                        self.rules.retain(|(_, before)| {
                            let part = matches!(
                                (before, &target),
                                (Target::Subcommand(of, _), Target::Command(name)) if of == name
                            );
                            !part && *before != target
                        });
                        self.rules.push((kind == "+", target));
                    }
                    _ => return Err(invalid()),
                }
            }
        }

        Ok(())
    }

    fn allows_command(&self, spec: &Spec, args: &[Vec<u8>]) -> bool {
        // What everyone needs is only refused by name.
        let basic = spec.category == Category::Connection;

        self.rules
            .iter()
            .rev()
            .find(|(_, target)| match target {
                Target::All => !basic,
                Target::Group(group) => !basic && group.holds(spec),
                Target::Command(name) => *name == spec.name,
                Target::Subcommand(name, sub) => {
                    let given = args.get(1);
                    *name == spec.name
                        && given.is_some_and(|a| a.eq_ignore_ascii_case(sub.as_bytes()))
                }
            })
            .map_or(basic, |&(allow, _)| allow)
    }

    fn allows_key(&self, key: &[u8]) -> bool {
        self.keys.iter().any(|p| matches(p.as_bytes(), key))
    }

    fn allows_every_key(&self) -> bool {
        self.keys.iter().any(|p| p == "*")
    }

    /// The first channel of a command that is not allowed.
    fn refused_channel<'a>(&self, spec: &Spec, args: &'a [Vec<u8>]) -> Option<&'a Vec<u8>> {
        let mut names = args.get(1..).unwrap_or_default().iter();
        let covered = |name: &[u8]| self.channels.iter().any(|p| matches(p.as_bytes(), name));

        match spec.channels {
            Channels::None => None,
            Channels::First => names.next().filter(|n| !covered(n)),
            Channels::All => names.find(|n| !covered(n)),
            // A pattern could reach anywhere, so it must be granted as written.
            Channels::Patterns => names.find(|n| {
                !self
                    .channels
                    .iter()
                    .any(|p| p == "*" || p.as_bytes() == n.as_slice())
            }),
        }
    }

    /// `on` or `off`, and whether any password will do.
    pub fn flags(&self) -> Vec<&'static str> {
        let mut out = vec![if self.enabled { "on" } else { "off" }];
        out.extend(self.nopass.then_some("nopass"));
        out
    }

    /// The hashes of its passwords.
    pub fn passwords(&self) -> impl Iterator<Item = &String> {
        self.passwords.iter()
    }

    /// Its keys, as rules.
    pub fn key_rules(&self) -> Vec<String> {
        self.keys.iter().map(|k| format!("~{k}")).collect()
    }

    /// Its channels, as rules.
    pub fn channel_rules(&self) -> Vec<String> {
        self.channels.iter().map(|c| format!("&{c}")).collect()
    }

    /// Its databases, as a rule; empty if there are none.
    pub fn database_rule(&self) -> String {
        match self.dbs {
            DbSet::ALL => "alldbs".into(),
            DbSet::NONE => String::new(),
            dbs => {
                let dbs: Vec<_> = dbs.iter().map(|db| db.to_string()).collect();
                format!("db={}", dbs.join(","))
            }
        }
    }

    /// Its commands, as rules.
    pub fn command_rules(&self) -> Vec<String> {
        let rules = self.rules.iter().map(|(allow, target)| {
            let sign = if *allow { '+' } else { '-' };

            let name = match target {
                Target::All => "@all".into(),
                Target::Group(group) => format!("@{}", group.name),
                Target::Command(name) => name.to_lowercase(),
                Target::Subcommand(name, sub) => format!("{name}|{sub}").to_lowercase(),
            };

            format!("{sign}{name}")
        });
        let mut rules: Vec<String> = rules.collect();

        // Valkey says so, too, when what is allowed starts from nothing.
        if !rules.first().is_some_and(|rule| rule.ends_with("@all")) {
            rules.insert(0, "-@all".into());
        }

        rules
    }

    /// The rules that recreate this user.
    pub fn describe(&self) -> Vec<String> {
        let mut out: Vec<String> = self.flags().into_iter().map(String::from).collect();
        out.extend(self.passwords.iter().map(|p| format!("#{p}")));
        out.extend(self.key_rules());

        // Written as Valkey does, whose default may be every channel.
        if !self.channels.iter().any(|c| c == "*") {
            out.push("resetchannels".into());
        }

        out.extend(self.channel_rules());

        // Left out where older versions knew no such rule.
        match self.dbs {
            DbSet::ALL => {}
            DbSet::NONE => out.push("resetdbs".into()),
            _ => out.push(self.database_rule()),
        }

        out.extend(self.command_rules());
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

    /// Whether `name` may run `args` in database `at`, or why not.
    pub fn check(
        &self,
        name: &str,
        spec: &Spec,
        at: DbIndex,
        args: &[Vec<u8>],
    ) -> Result<(), Denial> {
        let denied = |reason, object: &[u8], message: String| {
            Err(Denial {
                reason,
                object: object.to_vec(),
                message,
            })
        };
        let Some(user) = self.users.get(name).filter(|u| u.enabled) else {
            let command = spec.name.to_lowercase();
            let message = "NOAUTH Authentication required.".into();
            return denied(Reason::Auth, command.as_bytes(), message);
        };

        Self::check_rules(name, user, spec, at, args)
    }

    /// Like `check`, whether or not the user may log in.
    pub fn check_rules(
        name: &str,
        user: &User,
        spec: &Spec,
        at: DbIndex,
        args: &[Vec<u8>],
    ) -> Result<(), Denial> {
        let denied = |reason, object: &[u8], message: String| {
            Err(Denial {
                reason,
                object: object.to_vec(),
                message,
            })
        };

        let beyond = reached(spec, at, args).without(user.dbs);

        if let Some(db) = beyond.iter().next() {
            return denied(
                Reason::Database,
                db.to_string().as_bytes(),
                NO_DATABASE.into(),
            );
        }

        if !user.allows_command(spec, args) {
            let sub = spec.subcommand(args);
            let command = sub.map_or_else(|| spec.name.to_lowercase(), |s| spec.full_name(s));
            let message =
                format!("NOPERM User {name} has no permissions to run the '{command}' command");
            return denied(Reason::Command, command.as_bytes(), message);
        }

        // Its patterns name keys that cannot be told before it runs.
        let sorts = matches!(spec.command, Command::Sort(_));

        if sorts && !user.allows_every_key() && sort_reaches_further(args) {
            let message = "NOPERM BY and GET of SORT need access to all keys".into();
            return denied(Reason::Key, b"*", message);
        }

        if let Some(key) = spec.keys(args).find(|k| !user.allows_key(k)) {
            return denied(
                Reason::Key,
                key,
                "NOPERM No permissions to access a key".into(),
            );
        }

        if let Some(channel) = user.refused_channel(spec, args) {
            return denied(
                Reason::Channel,
                channel,
                "NOPERM No permissions to access a channel".into(),
            );
        }

        Ok(())
    }

    /// Whether a user may use database `db`.
    pub fn allows_database(&self, name: &str, db: DbIndex) -> bool {
        self.users.get(name).is_some_and(|u| u.dbs.holds(db))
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
