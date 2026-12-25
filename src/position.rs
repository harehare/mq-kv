//! The numbers replication goes by, each a type of its own so that one is never
//! taken for another: all are a `u64` underneath.

use std::fmt;
use std::num::ParseIntError;
use std::ops::{Add, AddAssign};
use std::str::FromStr;

macro_rules! number {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(u64);

        impl $name {
            /// The one with this number.
            pub const fn new(number: u64) -> Self {
                Self(number)
            }

            /// Its number.
            pub const fn get(self) -> u64 {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                // Keeps the width and padding asked for.
                fmt::Display::fmt(&self.0, f)
            }
        }

        impl FromStr for $name {
            type Err = ParseIntError;

            fn from_str(text: &str) -> Result<Self, Self::Err> {
                text.parse().map(Self)
            }
        }
    };
}

number! {
    /// A term, after Raft's: each new primary starts a later one.
    Term
}

number! {
    /// A place in a primary's replication stream, in bytes.
    Offset
}

number! {
    /// Which primary's stream an offset is in. 0 stands for none.
    HistoryId
}

number! {
    /// A place in this server's own append-only file, in bytes written since it
    /// was opened.
    LogPos
}

impl Term {
    /// The one after.
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl Offset {
    /// Past every place there is.
    pub const MAX: Self = Self(u64::MAX);

    /// The bytes from `start` to here, or `None` if this is before it.
    pub fn since(self, start: Self) -> Option<u64> {
        self.0.checked_sub(start.0)
    }

    /// `bytes` before here, stopping at the beginning.
    pub fn back(self, bytes: u64) -> Self {
        Self(self.0.saturating_sub(bytes))
    }
}

impl Add<u64> for Offset {
    type Output = Self;

    fn add(self, bytes: u64) -> Self {
        Self(self.0 + bytes)
    }
}

impl AddAssign<u64> for Offset {
    fn add_assign(&mut self, bytes: u64) {
        self.0 += bytes;
    }
}
