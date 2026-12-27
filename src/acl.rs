//! Users, their passwords and roles, and which commands and keys each may use.

use crate::command::databases::reached;
use crate::command::docs::keys_used;
use crate::command::sort;
use crate::command::table::Command;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use aws_lc_rs::digest::{SHA256, digest};

use crate::command::table::{self, Category, Channels, Group, Spec};
use crate::db::{DbIndex, DbSet};
use crate::glob::matches;

/// Said of a rule that is not one.
const SYNTAX: &str = "Syntax error";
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
/// In the order in which one is told when several rules refuse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    /// The password, or the user.
    Auth,
    /// They may not use the database.
    Database,
    /// They may not run the command.
    Command,
    /// They may not use the key.
    Key,
    /// They may not use the channel.
    Channel,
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
#[derive(Debug, Clone, Default, PartialEq)]
pub struct User {
    /// Whether the user may authenticate.
    pub enabled: bool,
    nopass: bool,
    passwords: BTreeSet<String>,
    /// What it may do by itself.
    pub grants: GrantSet,
    /// The names of its roles, each of which is there.
    roles: Vec<String>,
}

/// What a user or a role may do. A command has to be allowed by one of these
/// alone: the commands of one do not go with the keys of another.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GrantSet {
    /// What rules outside of parentheses are about.
    pub own: Grants,
    /// One for each `(rule ...)`.
    pub selectors: Vec<Grants>,
}

/// What a command does with a key, or a pattern allows.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Access {
    read: bool,
    write: bool,
}

impl Access {
    const READ: Self = Self {
        read: true,
        write: false,
    };
    const WRITE: Self = Self {
        read: false,
        write: true,
    };
    const ALL: Self = Self {
        read: true,
        write: true,
    };

    /// What a command needs, from how `docs::keys_used` says it uses the key.
    /// One that neither tells nor changes what the key holds, such as `TYPE`,
    /// needs nothing but a pattern for the key.
    fn needed(uses: &str) -> Self {
        // Not known, so that nothing is let through for want of an entry.
        if uses.is_empty() {
            return Self::ALL;
        }

        let has = |word: &str| uses.split_whitespace().any(|w| w == word);
        Self {
            read: has("access"),
            write: has("update") || has("insert") || has("delete"),
        }
    }

    fn covers(self, needed: Self) -> bool {
        self.read >= needed.read && self.write >= needed.write
    }

    /// How a rule starts that allows this.
    fn sign(self) -> &'static str {
        match (self.read, self.write) {
            (true, true) => "~",
            (true, false) => "%R~",
            (false, _) => "%W~",
        }
    }
}

/// Keys as a glob pattern, and what may be done with them.
#[derive(Debug, Clone, PartialEq)]
struct KeyPattern {
    glob: String,
    access: Access,
}

/// Takes a glob pattern unless it has spaces. In a file, what comes after one
/// would be a rule, or after a line break even a user, of its own.
fn pattern(glob: &str) -> Option<String> {
    let splits = |c: char| c.is_whitespace() || c == '\0';
    (!glob.contains(splits)).then(|| glob.to_string())
}

impl KeyPattern {
    /// Reads `~glob`, `%R~glob`, `%W~glob` or `%RW~glob`.
    fn parse(rule: &str) -> Option<Self> {
        let (sign, glob) = rule.split_once('~')?;
        let access = match sign.to_ascii_uppercase().as_str() {
            "" | "%RW" | "%WR" => Access::ALL,
            "%R" => Access::READ,
            "%W" => Access::WRITE,
            _ => return None,
        };
        Some(Self {
            glob: pattern(glob)?,
            access,
        })
    }

    fn is_all(&self) -> bool {
        self.glob == "*" && self.access == Access::ALL
    }
}

/// The rules of a user, of a role, or in one pair of parentheses.
#[derive(Debug, Clone, PartialEq)]
pub struct Grants {
    /// Applied in order; the last that matches decides.
    rules: Vec<(bool, Target)>,
    keys: Vec<KeyPattern>,
    /// Pub/Sub channels, as glob patterns.
    channels: Vec<String>,
    dbs: DbSet,
}

impl Default for Grants {
    fn default() -> Self {
        Self {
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
            let n: i64 = n.parse().map_err(|_| SYNTAX)?;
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
    /// Applies a rule about the user itself. False if it is not one.
    fn apply(&mut self, rule: &str) -> Result<bool, &'static str> {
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
            "reset" => *self = Self::default(),
            "resetroles" => self.roles.clear(),
            _ => {
                let Some((kind, rest)) = rule.split_at_checked(1) else {
                    return Ok(false);
                };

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
                            return Err(SYNTAX);
                        }

                        let hash = rest.to_ascii_lowercase();

                        if kind == "#" {
                            self.nopass = false;
                            self.passwords.insert(hash);
                        } else {
                            self.passwords.remove(&hash);
                        }
                    }
                    _ => return Ok(false),
                }
            }
        }

        Ok(true)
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

    /// The names of its roles.
    pub fn roles(&self) -> &[String] {
        &self.roles
    }

    /// The rules that recreate this user.
    fn describe(&self) -> Vec<String> {
        let mut out: Vec<String> = self.flags().into_iter().map(String::from).collect();
        out.extend(self.passwords.iter().map(|p| format!("#{p}")));
        out.extend(self.grants.describe());

        if !self.roles.is_empty() {
            out.push(format!("role={}", self.roles.join(",")));
        }

        out
    }
}

impl GrantSet {
    fn apply(&mut self, rule: &str) -> Result<(), &'static str> {
        let inside = rule.strip_prefix('(').and_then(|r| r.strip_suffix(')'));

        if let Some(rules) = inside {
            let mut selector = Grants::default();

            for rule in rules.split_whitespace() {
                // Read back, it would close the parentheses.
                if rule.ends_with(')') {
                    return Err(SYNTAX);
                }

                selector.apply(rule)?;
            }

            self.selectors.push(selector);
            return Ok(());
        }

        if rule.eq_ignore_ascii_case("clearselectors") {
            self.selectors.clear();
            return Ok(());
        }

        self.own.apply(rule)
    }

    fn all(&self) -> impl Iterator<Item = &Grants> {
        std::iter::once(&self.own).chain(&self.selectors)
    }

    /// The rules that recreate them.
    fn describe(&self) -> Vec<String> {
        let mut out = self.own.describe();
        let selectors = self.selectors.iter();
        out.extend(selectors.map(|s| format!("({})", s.describe().join(" "))));
        out
    }
}

/// Puts what was split at the spaces in a pair of parentheses together again.
fn grouped(rules: &[String]) -> Result<Vec<String>, String> {
    let mut out: Vec<String> = Vec::new();
    // The rule that a parenthesis was opened in, and not closed yet.
    let mut open: Option<&String> = None;

    for rule in rules {
        match out.last_mut().filter(|_| open.is_some()) {
            Some(last) => {
                last.push(' ');
                last.push_str(rule);
            }
            None => {
                out.push(rule.clone());
                open = rule.starts_with('(').then_some(rule);
            }
        }

        if rule.ends_with(')') {
            open = None;
        }
    }

    match open {
        None => Ok(out),
        Some(rule) => Err(format!(
            "ERR Unmatched parenthesis in acl selector starting at '{rule}'."
        )),
    }
}

impl Grants {
    /// Adds a pattern, or what it allows to the same one.
    fn allow_keys(&mut self, rule: &str) -> Result<(), &'static str> {
        let new = KeyPattern::parse(rule).ok_or(SYNTAX)?;

        let held = match self.keys.iter().position(|k| k.glob == new.glob) {
            Some(at) => {
                let held = &mut self.keys[at];
                held.access.read |= new.access.read;
                held.access.write |= new.access.write;
                at
            }
            None => {
                self.keys.push(new);
                self.keys.len() - 1
            }
        };

        // Nothing is left for the others to allow.
        if self.keys[held].is_all() {
            self.keys.swap(0, held);
            self.keys.truncate(1);
        }

        Ok(())
    }

    fn apply(&mut self, rule: &str) -> Result<(), &'static str> {
        match rule.to_ascii_lowercase().as_str() {
            "allkeys" => self.allow_keys("~*")?,
            "resetkeys" => self.keys.clear(),
            "allchannels" => self.channels = vec!["*".into()],
            "resetchannels" => self.channels.clear(),
            "allcommands" => self.rules = vec![(true, Target::All)],
            "nocommands" => self.rules.clear(),
            "alldbs" => self.dbs = DbSet::ALL,
            "resetdbs" => self.dbs = DbSet::NONE,
            lower if lower.starts_with("db=") => self.dbs = databases(&lower[3..])?,
            _ => {
                let (kind, rest) = rule.split_at_checked(1).ok_or(SYNTAX)?;

                match kind {
                    "~" | "%" => self.allow_keys(rule)?,
                    "&" => {
                        let new = pattern(rest).ok_or(SYNTAX)?;

                        if rest == "*" {
                            self.channels.clear();
                        }

                        self.channels.push(new);
                    }
                    "+" | "-" => {
                        let target = target(rest)?;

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
                    _ => return Err(SYNTAX),
                }
            }
        }

        Ok(())
    }

    /// Whether a rule allows or refuses a command, if one is about it. What
    /// everyone needs is only decided by name.
    fn decides(&self, spec: &Spec, args: &[Vec<u8>]) -> Option<bool> {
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
            .map(|&(allow, _)| allow)
    }

    /// Whether these alone allow a command of the user `name`. `basic` if it is
    /// allowed where no rule is about it.
    fn check(
        &self,
        name: &str,
        spec: &Spec,
        at: DbIndex,
        args: &[Vec<u8>],
        basic: bool,
    ) -> Result<(), Denial> {
        let denied = |reason, object: &[u8], message: String| {
            Err(Denial {
                reason,
                object: object.to_vec(),
                message,
            })
        };

        let beyond = reached(spec, at, args).without(self.dbs);

        if let Some(db) = beyond.iter().next() {
            return denied(
                Reason::Database,
                db.to_string().as_bytes(),
                NO_DATABASE.into(),
            );
        }

        if !self.decides(spec, args).unwrap_or(basic) {
            let sub = spec.subcommand(args);
            let command = sub.map_or_else(|| spec.name.to_lowercase(), |s| spec.full_name(s));
            let message =
                format!("NOPERM User {name} has no permissions to run the '{command}' command");
            return denied(Reason::Command, command.as_bytes(), message);
        }

        // Its patterns name keys that cannot be told before it runs.
        let sorts = matches!(spec.command, Command::Sort(_));

        if sorts && !self.reads_every_key() && sort_reaches_further(args) {
            let message = "NOPERM BY and GET of SORT need access to all keys".into();
            return denied(Reason::Key, b"*", message);
        }

        if let Some(key) = self.refused_key(spec, args) {
            return denied(
                Reason::Key,
                key,
                "NOPERM No permissions to access a key".into(),
            );
        }

        if let Some(channel) = self.refused_channel(spec, args) {
            return denied(
                Reason::Channel,
                channel,
                "NOPERM No permissions to access a channel".into(),
            );
        }

        Ok(())
    }

    fn allows_key(&self, key: &[u8], needed: Access) -> bool {
        self.keys
            .iter()
            .any(|p| p.access.covers(needed) && matches(p.glob.as_bytes(), key))
    }

    /// The first key of a command that may not be used the way it does.
    fn refused_key<'a>(&self, spec: &Spec, args: &'a [Vec<u8>]) -> Option<&'a [u8]> {
        // The most that a command of its category does with a key.
        let most = match spec.category {
            Category::Read => Access::READ,
            _ => Access::ALL,
        };
        let refused = spec.keys(args).find(|k| !self.allows_key(k, most))?;

        // It only takes looking up how keys are used if that matters.
        if self.keys.iter().all(|p| p.access == Access::ALL) {
            return Some(refused);
        }

        keys_used(spec, args)
            .into_iter()
            .find(|(key, uses)| !self.allows_key(key, Access::needed(uses)))
            .map(|(key, _)| key)
    }

    /// Whether there is a command they allow.
    fn allows_any(&self) -> bool {
        self.rules.iter().any(|&(allow, _)| allow)
    }

    /// Whether they allow reading whatever key there is.
    fn reads_every_key(&self) -> bool {
        let mut keys = self.keys.iter();
        keys.any(|p| p.glob == "*" && p.access.covers(Access::READ))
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

    /// Its keys, as rules.
    pub fn key_rules(&self) -> Vec<String> {
        self.keys
            .iter()
            .map(|k| format!("{}{}", k.access.sign(), k.glob))
            .collect()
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

    /// The rules that recreate them.
    fn describe(&self) -> Vec<String> {
        let mut out = self.key_rules();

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

/// All the users of a server, and the roles they can have.
pub struct Acl {
    users: BTreeMap<String, User>,
    roles: BTreeMap<String, GrantSet>,
}

impl Default for Acl {
    fn default() -> Self {
        let user = User {
            enabled: true,
            nopass: true,
            grants: GrantSet {
                own: Grants {
                    rules: vec![(true, Target::All)],
                    keys: KeyPattern::parse("~*").into_iter().collect(),
                    channels: vec!["*".into()],
                    ..Grants::default()
                },
                selectors: Vec::new(),
            },
            ..User::default()
        };
        Self {
            users: BTreeMap::from([("default".into(), user)]),
            roles: BTreeMap::new(),
        }
    }
}

impl Acl {
    /// The rules of `name` alone, to check commands with elsewhere.
    pub fn only(&self, name: &str) -> Self {
        let user = self.users.get(name);
        let roles = user.into_iter().flat_map(|user| &user.roles);
        let roles = roles.filter_map(|name| Some((name.clone(), self.roles.get(name)?.clone())));

        Self {
            roles: roles.collect(),
            users: user
                .map(|user| (name.to_string(), user.clone()))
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

        for rule in &grouped(rules)? {
            self.apply(&mut user, rule)
                .map_err(|why| format!("ERR Error in ACL SETUSER modifier '{rule}': {why}"))?;
        }

        self.users.insert(name.into(), user);
        Ok(())
    }

    fn apply(&self, user: &mut User, rule: &str) -> Result<(), &'static str> {
        let roles = rule
            .split_at_checked(5)
            .filter(|(kind, _)| kind.eq_ignore_ascii_case("role="));

        if let Some((_, names)) = roles {
            user.roles = self.known_roles(names)?;
            return Ok(());
        }

        if user.apply(rule)? {
            return Ok(());
        }

        user.grants.apply(rule)
    }

    /// Reads `reader,writer`, which must all be there.
    fn known_roles(&self, list: &str) -> Result<Vec<String>, &'static str> {
        let mut roles = Vec::new();

        for name in list.split(',') {
            if name.is_empty() {
                return Err(SYNTAX);
            }

            if !self.roles.contains_key(name) {
                return Err("The specified ACL role does not exist");
            }

            if !roles.iter().any(|role| role == name) {
                roles.push(name.to_string());
            }
        }

        Ok(roles)
    }

    /// Creates a role or changes it, for all who have it. Applies every rule,
    /// or none if one is invalid.
    pub fn set_role(&mut self, name: &str, rules: &[String]) -> Result<(), String> {
        if name.is_empty() {
            return Err("ERR Role names can't be empty".into());
        }

        if !name.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("ERR Role names can only contain printable ASCII characters".into());
        }

        // They would not be read back from a list or a file.
        if name.contains(',') {
            return Err("ERR Role names can't contain commas".into());
        }

        if name.contains(['"', '\'', '\\']) {
            return Err("ERR Role names can't contain quotes or backslashes".into());
        }

        let mut role = self.roles.get(name).cloned().unwrap_or_default();

        for rule in &grouped(rules)? {
            role.apply(rule)
                .map_err(|why| format!("ERR Error in ACL SETROLE modifier '{rule}': {why}"))?;
        }

        self.roles.insert(name.into(), role);
        Ok(())
    }

    /// Deletes roles, telling how many there were, or none if a user has one.
    pub fn remove_roles(&mut self, names: &[String]) -> Result<usize, String> {
        if let Some(name) = names.iter().find(|n| self.holders(n).next().is_some()) {
            return Err(format!(
                "ERR Role '{name}' is assigned to one or more users. Remove it from them first."
            ));
        }

        let removed = names.iter().filter(|n| self.roles.remove(*n).is_some());
        Ok(removed.count())
    }

    /// The role called `name`.
    pub fn role(&self, name: &str) -> Option<&GrantSet> {
        self.roles.get(name)
    }

    /// Every role name.
    pub fn role_names(&self) -> impl Iterator<Item = &String> {
        self.roles.keys()
    }

    /// The names of the users who have a role.
    pub fn holders(&self, role: &str) -> impl Iterator<Item = &String> {
        let holds = move |user: &User| user.roles.iter().any(|r| r == role);
        self.users
            .iter()
            .filter(move |(_, user)| holds(user))
            .map(|(name, _)| name)
    }

    /// What a user may do by itself, then by each of its roles.
    fn grants_of<'a>(&'a self, user: &'a User) -> impl Iterator<Item = &'a Grants> {
        let roles = user.roles.iter().filter_map(|name| self.roles.get(name));
        std::iter::once(&user.grants)
            .chain(roles)
            .flat_map(GrantSet::all)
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

        self.check_rules(name, user, spec, at, args)
    }

    /// Like `check`, whether or not the user may log in.
    pub fn check_rules(
        &self,
        name: &str,
        user: &User,
        spec: &Spec,
        at: DbIndex,
        args: &[Vec<u8>],
    ) -> Result<(), Denial> {
        // What everyone needs, unless the user is refused it by name.
        let basic = spec.category == Category::Connection
            && user.grants.own.decides(spec, args).unwrap_or(true);
        let mut denial = None;

        for grants in self.grants_of(user) {
            // One that allows nothing does not open databases to `SELECT`.
            let basic = basic && (std::ptr::eq(grants, &user.grants.own) || grants.allows_any());
            let Err(new) = grants.check(name, spec, at, args, basic) else {
                return Ok(());
            };

            // Told of what comes closest to being allowed.
            if denial
                .as_ref()
                .is_none_or(|d: &Denial| new.reason > d.reason)
            {
                denial = Some(new);
            }
        }

        denial.map_or(Ok(()), Err)
    }

    /// Whether a user may use database `db`.
    pub fn allows_database(&self, name: &str, db: DbIndex) -> bool {
        self.any_grants(name, |grants| grants.dbs.holds(db))
    }

    /// Whether a user may read the key `key` of database `db`.
    pub fn may_read(&self, name: &str, db: DbIndex, key: &[u8]) -> bool {
        self.any_grants(name, |grants| {
            grants.dbs.holds(db) && grants.allows_key(key, Access::READ)
        })
    }

    fn any_grants(&self, name: &str, allow: impl FnMut(&Grants) -> bool) -> bool {
        let user = self.users.get(name);
        user.is_some_and(|user| self.grants_of(user).any(allow))
    }

    /// One `role NAME RULE...` line per role, then `user NAME RULE...` ones.
    pub fn to_file(&self) -> String {
        let roles = self.roles.iter().map(|(n, r)| ("role", n, r.describe()));
        let users = self.users.iter().map(|(n, u)| ("user", n, u.describe()));
        roles
            .chain(users)
            .map(|(kind, name, rules)| format!("{kind} {name} {}\n", rules.join(" ")))
            .collect()
    }

    /// A hash of all of it, the same on servers with the same users and roles.
    pub fn digest(&self) -> String {
        hash(self.to_file().as_bytes())
    }

    /// Reads what `to_file` wrote.
    pub fn from_file(text: &str) -> Result<Self, String> {
        let mut acl = Self::default();
        let mut users = Vec::new();

        for (number, line) in (1..).zip(text.lines()) {
            let at_line = |e: String| format!("ACL file line {number}: {e}");
            let mut words = line.split_whitespace();

            match words.next() {
                None => {}
                Some(w) if w.starts_with('#') => {}
                Some("role") => {
                    let name = words.next().unwrap_or_default();

                    if acl.role(name).is_some() {
                        return Err(at_line(format!("role '{name}' is there twice")));
                    }

                    let rules: Vec<_> = words.map(String::from).collect();
                    acl.set_role(name, &rules).map_err(at_line)?;
                }
                // After all roles, as it may have one that comes later.
                Some("user") => users.push((number, words)),
                Some(_) => return Err(at_line("expected 'user' or 'role'".into())),
            }
        }

        for (number, mut words) in users {
            let name = words.next().unwrap_or_default();
            let mut rules = vec!["reset".to_string()];
            rules.extend(words.map(String::from));
            acl.set_user(name, &rules)
                .map_err(|e| format!("ACL file line {number}: {e}"))?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::docs;

    #[test]
    fn a_rule_cannot_turn_into_others_in_a_file() {
        let mut acl = Acl::default();
        let before = acl.to_file();

        for rule in [
            "~a +@all",
            "%R~a\nuser y on nopass ~* +@all",
            "&a\tb",
            "~a\u{3000}+@all",
            "~a\0",
            "(~a) +get)",
            "(&a) ~b)",
        ] {
            assert!(acl.set_user("eve", &[rule.into()]).is_err(), "{rule:?}");
            assert!(acl.set_role("r", &[rule.into()]).is_err(), "{rule:?}");
        }

        assert_eq!(acl.to_file(), before);

        for rule in ["~a)", "~(a", "(~(a &b(c)", "&\"a\\"] {
            acl.set_user("eve", &["reset".into(), rule.into()]).unwrap();
            let again = Acl::from_file(&acl.to_file()).unwrap();
            assert_eq!(again.to_file(), acl.to_file());
        }
    }

    #[test]
    fn reading_and_writing_every_key_leaves_no_other_pattern() {
        let mut grants = Grants::default();

        for rule in ["%W~a*", "%R~*", "~b", "%W~*"] {
            grants.allow_keys(rule).unwrap();
        }

        let globs: Vec<_> = grants.keys.iter().map(|k| (&*k.glob, k.access)).collect();
        assert_eq!(globs, [("*", Access::ALL)]);
    }

    #[test]
    fn watching_and_info_are_in_the_categories_of_valkey() {
        let held = |group: &str, command: &str| {
            let group = table::GROUPS.iter().find(|g| g.name == group).unwrap();
            group.commands().iter().any(|c| c == command)
        };
        assert!(!held("read", "watch") && held("transaction", "watch"));
        assert!(!held("admin", "info") && held("dangerous", "info"));
        assert!(held("read", "get") && held("admin", "monitor"));
    }

    #[test]
    fn it_is_known_how_every_command_uses_its_keys() {
        // `refused_key` relies on commands that read not writing.
        // As in Valkey: it moves the group on, but not what the key holds.
        const ONLY_READS: [&str; 1] = ["XREADGROUP"];
        let mut wrong = Vec::new();

        for spec in table::COMMANDS {
            if matches!(spec.keys, table::Keys::None) {
                continue;
            }

            let subs = spec.command.subcommands();
            let mut all: Vec<_> = subs.iter().map(|sub| Some(*sub)).collect();
            all.extend(subs.is_empty().then_some(None));

            for sub in all {
                let uses = docs::uses(spec, sub);
                let writes = uses.iter().any(|uses| Access::needed(uses).write);
                let expected = match spec.category {
                    Category::Write => !ONLY_READS.contains(&spec.name),
                    Category::Read => false,
                    _ => writes,
                };

                let keyless = ["HELP", "DOCTOR", "MALLOC-STATS", "PURGE", "STATS"];

                if !sub.is_some_and(|sub| keyless.contains(&sub))
                    && (uses.is_empty() || writes != expected)
                {
                    wrong.push((spec.name, sub, uses));
                }
            }
        }

        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
