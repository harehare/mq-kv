//! What one rule says, read and written: about commands, keys, channels or
//! databases.

use std::fmt;

use super::RuleError;
use crate::command::table::{self, Group};
use crate::db::{DbIndex, DbSet};

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Target {
    All,
    Group(&'static Group),
    Command(&'static str),
    /// Of the command, the one subcommand.
    Subcommand(&'static str, &'static str),
}

/// Whether a command rule lets through or keeps out.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Verdict {
    Allow,
    Deny,
}

/// `+` or `-` and what it is about.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct CommandRule {
    pub verdict: Verdict,
    pub target: Target,
}

impl CommandRule {
    /// `+@all`.
    pub const ALL: Self = Self {
        verdict: Verdict::Allow,
        target: Target::All,
    };
}

impl fmt::Display for CommandRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sign = match self.verdict {
            Verdict::Allow => '+',
            Verdict::Deny => '-',
        };
        let name = match self.target {
            Target::All => "@all".into(),
            Target::Group(group) => format!("@{}", group.name),
            Target::Command(name) => name.to_lowercase(),
            Target::Subcommand(name, sub) => format!("{name}|{sub}").to_lowercase(),
        };

        write!(f, "{sign}{name}")
    }
}

pub(super) fn target(name: &str) -> Result<Target, RuleError> {
    if let Some(group) = name.strip_prefix('@') {
        return if group.eq_ignore_ascii_case("all") {
            Ok(Target::All)
        } else {
            Group::named(group)
                .map(Target::Group)
                .ok_or(RuleError::UnknownCommand)
        };
    }

    let (name, sub) = match name.split_once('|') {
        Some((name, sub)) => (name, Some(sub)),
        None => (name, None),
    };
    let spec = table::lookup(name.as_bytes()).ok_or(RuleError::UnknownCommand)?;
    let Some(sub) = sub else {
        return Ok(Target::Command(spec.name));
    };

    let known = spec.command.subcommands();

    if known.is_empty() {
        return Err(RuleError::FirstArg);
    }

    let found = known.iter().find(|k| k.eq_ignore_ascii_case(sub));
    found
        .map(|sub| Target::Subcommand(spec.name, sub))
        .ok_or(RuleError::UnknownCommand)
}

/// What a command does with a key, or a pattern allows.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct Access {
    pub read: bool,
    pub write: bool,
}

impl Access {
    pub const READ: Self = Self {
        read: true,
        write: false,
    };
    pub const WRITE: Self = Self {
        read: false,
        write: true,
    };
    pub const ALL: Self = Self {
        read: true,
        write: true,
    };

    /// What a command needs, from how `docs::keys_used` says it uses the key.
    /// One that neither tells nor changes what the key holds, such as `TYPE`,
    /// needs nothing but a pattern for the key.
    pub fn needed(uses: &str) -> Self {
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

    pub fn covers(self, needed: Self) -> bool {
        self.read >= needed.read && self.write >= needed.write
    }

    /// How a rule starts that allows this.
    pub fn sign(self) -> &'static str {
        match (self.read, self.write) {
            (true, true) => "~",
            (true, false) => "%R~",
            (false, _) => "%W~",
        }
    }
}

/// Keys as a glob pattern, and what may be done with them.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct KeyPattern {
    pub glob: String,
    pub access: Access,
}

impl KeyPattern {
    /// Reads `~glob`, `%R~glob`, `%W~glob` or `%RW~glob`.
    pub fn parse(rule: &str) -> Option<Self> {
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

    pub fn is_all(&self) -> bool {
        self.glob == "*" && self.access == Access::ALL
    }
}

/// Takes a glob pattern unless it has spaces. In a file, what comes after one
/// would be a rule, or after a line break even a user, of its own.
pub(super) fn pattern(glob: &str) -> Option<String> {
    let splits = |c: char| c.is_whitespace() || c == '\0';
    (!glob.contains(splits)).then(|| glob.to_string())
}

/// Reads `0,3,5`.
pub(super) fn databases(list: &str) -> Result<DbSet, RuleError> {
    list.split(',')
        .map(|n| {
            let n: i64 = n.parse().map_err(|_| RuleError::Syntax)?;
            DbIndex::new(n).ok_or(RuleError::DatabaseRange)
        })
        .collect()
}
