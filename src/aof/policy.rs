//! What can be set about the append-only file.

/// When appended commands reach the disk.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Fsync {
    /// Before replying.
    Always,
    /// About once a second, on another thread.
    #[default]
    EverySec,
    /// Left to the OS.
    No,
}

impl Fsync {
    /// The name used by `CONFIG`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Always => "always",
            Self::EverySec => "everysec",
            Self::No => "no",
        }
    }
}

impl std::str::FromStr for Fsync {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "always" => Ok(Self::Always),
            "everysec" => Ok(Self::EverySec),
            "no" => Ok(Self::No),
            _ => Err(format!("unknown fsync policy '{s}'")),
        }
    }
}

/// When to rewrite without being asked.
#[derive(Debug, Clone, Copy)]
pub struct AutoRewrite {
    /// Size in bytes below which the file is not rewritten.
    pub min_size: u64,
    /// Growth over the size after the last rewrite. 0 turns it off.
    pub percentage: u64,
}

impl Default for AutoRewrite {
    fn default() -> Self {
        Self {
            min_size: 64 * 1024 * 1024,
            percentage: 100,
        }
    }
}
