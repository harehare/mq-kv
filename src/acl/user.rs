//! An account and what is its own.

use std::collections::BTreeSet;

use super::{GrantSet, PasswordHash, RuleError};

/// An account: whether it may log in, its passwords and what it may do.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct User {
    /// Whether the user may authenticate.
    pub enabled: bool,
    pub(super) nopass: bool,
    pub(super) passwords: BTreeSet<PasswordHash>,
    /// What it may do by itself.
    pub grants: GrantSet,
    /// The names of its roles, each of which is there.
    pub(super) roles: Vec<String>,
}

impl User {
    /// Applies a rule about the user itself. `None` if it is not one.
    pub(super) fn apply(&mut self, rule: &str) -> Option<Result<(), RuleError>> {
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
                let (kind, rest) = rule.split_at_checked(1)?;

                match kind {
                    ">" => {
                        self.nopass = false;
                        self.passwords.insert(PasswordHash::of(rest.as_bytes()));
                    }
                    "<" => {
                        self.passwords.remove(&PasswordHash::of(rest.as_bytes()));
                    }
                    "#" | "!" => {
                        let Some(hash) = PasswordHash::parse(rest) else {
                            return Some(Err(RuleError::Syntax));
                        };

                        if kind == "#" {
                            self.nopass = false;
                            self.passwords.insert(hash);
                        } else {
                            self.passwords.remove(&hash);
                        }
                    }
                    _ => return None,
                }
            }
        }

        Some(Ok(()))
    }

    /// `on` or `off`, and whether any password will do.
    pub fn flags(&self) -> Vec<&'static str> {
        let mut out = vec![if self.enabled { "on" } else { "off" }];
        out.extend(self.nopass.then_some("nopass"));
        out
    }

    /// The hashes of its passwords.
    pub fn passwords(&self) -> impl Iterator<Item = &PasswordHash> {
        self.passwords.iter()
    }

    /// The names of its roles.
    pub fn roles(&self) -> &[String] {
        &self.roles
    }

    /// The rules that recreate this user.
    pub(super) fn describe(&self) -> Vec<String> {
        let mut out: Vec<String> = self.flags().into_iter().map(String::from).collect();
        out.extend(self.passwords.iter().map(|p| format!("#{p}")));
        out.extend(self.grants.describe());

        if !self.roles.is_empty() {
            out.push(format!("role={}", self.roles.join(",")));
        }

        out
    }

    /// Whether it may log in with `password`.
    pub(super) fn accepts(&self, password: &[u8]) -> bool {
        let given = PasswordHash::of(password);
        self.enabled && (self.nopass || self.passwords.iter().any(|p| p.same(given)))
    }
}
