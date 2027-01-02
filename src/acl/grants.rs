//! What a user or a role may do, and whether that covers a command.

use super::rule::{Access, CommandRule, KeyPattern, Target, Verdict, databases, pattern, target};
use super::{Denial, NO_DATABASE, Reason, RuleError};
use crate::command::databases::reached;
use crate::command::docs::keys_used;
use crate::command::sort;
use crate::command::table::{Category, Channels, Command, Spec};
use crate::db::{DbIndex, DbSet};
use crate::glob::matches;

/// What a user or a role may do. A command has to be allowed by one of these
/// alone: the commands of one do not go with the keys of another.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct GrantSet {
    /// What rules outside of parentheses are about.
    pub own: Grants,
    /// One for each `(rule ...)`.
    pub selectors: Vec<Grants>,
}

impl GrantSet {
    pub(super) fn apply(&mut self, rule: &str) -> Result<(), RuleError> {
        let inside = rule.strip_prefix('(').and_then(|r| r.strip_suffix(')'));

        if let Some(rules) = inside {
            let mut selector = Grants::default();

            for rule in rules.split_whitespace() {
                // Read back, it would close the parentheses.
                if rule.ends_with(')') {
                    return Err(RuleError::Syntax);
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

    pub(super) fn all(&self) -> impl Iterator<Item = &Grants> {
        std::iter::once(&self.own).chain(&self.selectors)
    }

    /// The rules that recreate them.
    pub(super) fn describe(&self) -> Vec<String> {
        let mut out = self.own.describe();
        let selectors = self.selectors.iter();
        out.extend(selectors.map(|s| format!("({})", s.describe().join(" "))));
        out
    }
}

/// The rules of a user, of a role, or in one pair of parentheses.
#[derive(Debug, Clone, PartialEq)]
pub struct Grants {
    /// Applied in order; the last that matches decides.
    pub(super) rules: Vec<CommandRule>,
    pub(super) keys: Vec<KeyPattern>,
    /// Pub/Sub channels, as glob patterns.
    pub(super) channels: Vec<String>,
    pub(super) dbs: DbSet,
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

impl Grants {
    /// Adds a pattern, or what it allows to the same one.
    pub(super) fn allow_keys(&mut self, rule: &str) -> Result<(), RuleError> {
        let new = KeyPattern::parse(rule).ok_or(RuleError::Syntax)?;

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

    pub(super) fn apply(&mut self, rule: &str) -> Result<(), RuleError> {
        match rule.to_ascii_lowercase().as_str() {
            "allkeys" => self.allow_keys("~*")?,
            "resetkeys" => self.keys.clear(),
            "allchannels" => self.channels = vec!["*".into()],
            "resetchannels" => self.channels.clear(),
            "allcommands" => self.rules = vec![CommandRule::ALL],
            "nocommands" => self.rules.clear(),
            "alldbs" => self.dbs = DbSet::ALL,
            "resetdbs" => self.dbs = DbSet::NONE,
            lower if lower.starts_with("db=") => self.dbs = databases(&lower[3..])?,
            _ => {
                let (kind, rest) = rule.split_at_checked(1).ok_or(RuleError::Syntax)?;

                match kind {
                    "~" | "%" => self.allow_keys(rule)?,
                    "&" => {
                        let new = pattern(rest).ok_or(RuleError::Syntax)?;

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
                        self.rules.retain(|before| {
                            let part = matches!(
                                (before.target, target),
                                (Target::Subcommand(of, _), Target::Command(name)) if of == name
                            );
                            !part && before.target != target
                        });
                        let verdict = match kind {
                            "+" => Verdict::Allow,
                            _ => Verdict::Deny,
                        };
                        self.rules.push(CommandRule { verdict, target });
                    }
                    _ => return Err(RuleError::Syntax),
                }
            }
        }

        Ok(())
    }

    /// Whether a rule allows or refuses a command, if one is about it. What
    /// everyone needs is only decided by name.
    pub(super) fn decides(&self, spec: &Spec, args: &[Vec<u8>]) -> Option<Verdict> {
        let basic = spec.category == Category::Connection;

        self.rules
            .iter()
            .rev()
            .find(|rule| match rule.target {
                Target::All => !basic,
                Target::Group(group) => !basic && group.holds(spec),
                Target::Command(name) => name == spec.name,
                Target::Subcommand(name, sub) => {
                    let given = args.get(1);
                    name == spec.name
                        && given.is_some_and(|a| a.eq_ignore_ascii_case(sub.as_bytes()))
                }
            })
            .map(|rule| rule.verdict)
    }

    /// Whether these alone allow a command of the user `name`. `basic` if it is
    /// allowed where no rule is about it.
    pub(super) fn check(
        &self,
        name: &str,
        spec: &Spec,
        at: DbIndex,
        args: &[Vec<u8>],
        basic: bool,
    ) -> Result<(), Denial> {
        let beyond = reached(spec, at, args).without(self.dbs);

        if let Some(db) = beyond.iter().next() {
            let object = db.to_string();
            return Err(Denial::new(
                Reason::Database,
                object.as_bytes(),
                NO_DATABASE,
            ));
        }

        let allowed = self
            .decides(spec, args)
            .map_or(basic, |v| v == Verdict::Allow);

        if !allowed {
            let sub = spec.subcommand(args);
            let command = sub.map_or_else(|| spec.name.to_lowercase(), |s| spec.full_name(s));
            let message =
                format!("NOPERM User {name} has no permissions to run the '{command}' command");
            return Err(Denial::new(Reason::Command, command.as_bytes(), message));
        }

        // Its patterns name keys that cannot be told before it runs.
        let sorts = matches!(spec.command, Command::Sort(_));

        if sorts && !self.reads_every_key() && sort_reaches_further(args) {
            let message = "NOPERM BY and GET of SORT need access to all keys";
            return Err(Denial::new(Reason::Key, b"*", message));
        }

        if let Some(key) = self.refused_key(spec, args) {
            return Err(Denial::new(
                Reason::Key,
                key,
                "NOPERM No permissions to access a key",
            ));
        }

        if let Some(channel) = self.refused_channel(spec, args) {
            return Err(Denial::new(
                Reason::Channel,
                channel,
                "NOPERM No permissions to access a channel",
            ));
        }

        Ok(())
    }

    pub(super) fn allows_key(&self, key: &[u8], needed: Access) -> bool {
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

    /// Whether there is nothing they refuse.
    pub(super) fn allows_all(&self) -> bool {
        self.dbs == DbSet::ALL
            && self.rules == [CommandRule::ALL]
            && self.keys.iter().any(KeyPattern::is_all)
            && self.channels.iter().any(|c| c == "*")
    }

    /// Whether there is a command they allow.
    pub(super) fn allows_any(&self) -> bool {
        self.rules.iter().any(|rule| rule.verdict == Verdict::Allow)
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
        let mut rules: Vec<String> = self.rules.iter().map(ToString::to_string).collect();

        // Valkey says so, too, when what is allowed starts from nothing.
        if !rules.first().is_some_and(|rule| rule.ends_with("@all")) {
            rules.insert(0, "-@all".into());
        }

        rules
    }

    /// The rules that recreate them.
    pub(super) fn describe(&self) -> Vec<String> {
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

/// Whether a `SORT` asks for more than the keys it names.
fn sort_reaches_further(args: &[Vec<u8>]) -> bool {
    let options = args.get(2..).map(sort::Options::parse);
    // One that does not parse does not run.
    options.is_some_and(|o| o.is_ok_and(|o| o.reads_other_keys()))
}
