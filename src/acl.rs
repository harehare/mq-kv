//! Users, their passwords and roles, and which commands and keys each may use.

mod error;
mod file;
mod grants;
mod password;
mod rule;
mod user;

pub use grants::{GrantSet, Grants};
pub use password::PasswordHash;
pub use user::User;

use std::collections::BTreeMap;

use self::error::RuleError;
use self::file::grouped;
use self::rule::{Access, CommandRule, KeyPattern, Verdict};
use crate::command::table::{Category, Spec};
use crate::db::DbIndex;

/// What someone is told who may not use a database.
pub const NO_DATABASE: &str = "NOPERM No permissions to access database";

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

impl Denial {
    pub(super) fn new(reason: Reason, object: &[u8], message: impl Into<String>) -> Self {
        Self {
            reason,
            object: object.to_vec(),
            message: message.into(),
        }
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
                    rules: vec![CommandRule::ALL],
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

    fn apply(&self, user: &mut User, rule: &str) -> Result<(), RuleError> {
        let roles = rule
            .split_at_checked(5)
            .filter(|(kind, _)| kind.eq_ignore_ascii_case("role="));

        if let Some((_, names)) = roles {
            user.roles = self.known_roles(names)?;
            return Ok(());
        }

        match user.apply(rule) {
            Some(applied) => applied,
            None => user.grants.apply(rule),
        }
    }

    /// Reads `reader,writer`, which must all be there.
    fn known_roles(&self, list: &str) -> Result<Vec<String>, RuleError> {
        let mut roles = Vec::new();

        for name in list.split(',') {
            if name.is_empty() {
                return Err(RuleError::Syntax);
            }

            if !self.roles.contains_key(name) {
                return Err(RuleError::UnknownRole);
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
        let user = self.users.get(name);
        user.is_some_and(|user| user.accepts(password))
    }

    /// Whether `name` may run `args` in database `at`, or why not.
    pub fn check(
        &self,
        name: &str,
        spec: &Spec,
        at: DbIndex,
        args: &[Vec<u8>],
    ) -> Result<(), Denial> {
        let Some(user) = self.users.get(name).filter(|u| u.enabled) else {
            let command = spec.name.to_lowercase();
            let message = "NOAUTH Authentication required.";
            return Err(Denial::new(Reason::Auth, command.as_bytes(), message));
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
            && user.grants.own.decides(spec, args) != Some(Verdict::Deny);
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acl::rule::Access;
    use crate::command::docs;
    use crate::command::table;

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
