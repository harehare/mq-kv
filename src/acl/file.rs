//! Users and roles as lines of rules, as `ACL LIST` shows them and a file keeps
//! them.

use super::{Acl, PasswordHash};

/// Puts what was split at the spaces in a pair of parentheses together again.
pub(super) fn grouped(rules: &[String]) -> Result<Vec<String>, String> {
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

impl Acl {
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
        PasswordHash::of(self.to_file().as_bytes()).to_string()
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
