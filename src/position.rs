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
    /// Which claim to a slot of a cluster wins: the one of the later epoch.
    Epoch
}

number! {
    /// How many changes a server of a cluster has made to what it says of itself.
    Version
}

/// Others may tell of any number, up to the largest, so these stop there.
macro_rules! stops {
    ($($name:ident),*) => {
        $(impl $name {
            /// The one after this.
            pub const fn next(self) -> Self {
                Self(self.0.saturating_add(1))
            }
        })*
    };
}

stops!(Epoch, Version);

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
    /// How far ahead another server can be. Terms are counted up one by one, so
    /// one further on is made up, and taking it would leave none for the next.
    const REACH: u64 = 1 << 32;

    /// The one after.
    pub fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    /// Whether this can have been reached while another server is at `known`.
    pub fn is_in_reach_of(self, known: Self) -> bool {
        self.0.saturating_sub(known.0) <= Self::REACH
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
        // The bytes may be what another server says.
        Self(self.0.saturating_add(bytes))
    }
}

impl AddAssign<u64> for Offset {
    fn add_assign(&mut self, bytes: u64) {
        *self = *self + bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_from_others_neither_wrap_nor_run_away() {
        let last = Term::new(u64::MAX);
        assert_eq!(last.next(), last);
        assert!(!last.is_in_reach_of(Term::new(5)));
        assert!(Term::new(3).is_in_reach_of(Term::new(5)));
        assert!(Term::new(1000).is_in_reach_of(Term::new(5)));
        assert_eq!(Offset::new(5) + u64::MAX, Offset::MAX);
    }
}
