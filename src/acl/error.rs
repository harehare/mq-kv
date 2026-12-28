//! Why a rule is refused.

use std::fmt;

/// Why a rule is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RuleError {
    /// It is not a rule.
    Syntax,
    UnknownCommand,
    /// A subcommand of a command that has none.
    FirstArg,
    /// A database that there cannot be.
    DatabaseRange,
    UnknownRole,
}

impl fmt::Display for RuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Syntax => "Syntax error",
            Self::UnknownCommand => "Unknown command or category name in ACL",
            Self::FirstArg => "Allowing first-arg of a command is not supported",
            Self::DatabaseRange => "The provided database ID is out of range",
            Self::UnknownRole => "The specified ACL role does not exist",
        })
    }
}
