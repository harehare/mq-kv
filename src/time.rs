//! Times since the Unix epoch.

use std::fmt;

/// The clocks. A browser has its own, which the standard ones do not reach.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use std::time::{Instant, SystemTime, UNIX_EPOCH};
#[cfg(target_arch = "wasm32")]
pub(crate) use web_time::{Instant, SystemTime, UNIX_EPOCH};

/// The unit of a time argument.
#[derive(Debug, Clone, Copy)]
pub enum TimeUnit {
    /// Whole seconds.
    Seconds,
    /// Milliseconds.
    Millis,
}

impl TimeUnit {
    /// One unit in ms.
    pub fn millis(self) -> u64 {
        match self {
            Self::Seconds => 1000,
            Self::Millis => 1,
        }
    }
}

/// What a time argument counts from.
#[derive(Debug, Clone, Copy)]
pub enum TimeBase {
    /// A duration from the current time.
    Now,
    /// A point in time since the Unix epoch.
    Epoch,
}

impl TimeBase {
    /// The base in ms, when the current time is `now`.
    pub fn millis(self, now: u64) -> u64 {
        match self {
            Self::Now => now,
            Self::Epoch => 0,
        }
    }
}

/// A point in time, in ms. It is never past `i64::MAX`, which is how the log
/// reads it back: a time that could be written and not read would stop the
/// next start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnixMillis(u64);

impl UnixMillis {
    /// The latest there is.
    pub const MAX: Self = Self(i64::MAX as u64);

    /// `None` if it is later than `MAX`.
    pub fn new(ms: u64) -> Option<Self> {
        (ms <= Self::MAX.0).then_some(Self(ms))
    }

    /// `ms`, or `MAX` if it is later.
    pub fn saturating(ms: u64) -> Self {
        Self(ms.min(Self::MAX.0))
    }

    /// The time a command names with `amount`: the epoch if it comes to less
    /// than that, `None` if it is later than `MAX`.
    pub fn resolve(amount: i64, unit: TimeUnit, base: TimeBase, now: u64) -> Option<Self> {
        let ms = i128::from(amount) * i128::from(unit.millis()) + i128::from(base.millis(now));
        Self::new(u64::try_from(ms.max(0)).ok()?)
    }

    /// In ms.
    pub fn get(self) -> u64 {
        self.0
    }

    /// Whether it has come at `now`.
    pub fn is_due(self, now: u64) -> bool {
        self.0 <= now
    }
}

impl fmt::Display for UnixMillis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_the_log_cannot_read_cannot_be_made() {
        let resolve = |amount| UnixMillis::resolve(amount, TimeUnit::Seconds, TimeBase::Now, 1_000);

        assert_eq!(resolve(2), UnixMillis::new(3_000));
        assert_eq!(resolve(-5), UnixMillis::new(0));
        assert_eq!(resolve(i64::MIN), UnixMillis::new(0));
        assert_eq!(resolve(i64::MAX / 1000), None);
        assert_eq!(resolve(i64::MAX), None);
        assert_eq!(UnixMillis::new(u64::MAX), None);
        assert_eq!(UnixMillis::saturating(u64::MAX), UnixMillis::MAX);
    }
}
