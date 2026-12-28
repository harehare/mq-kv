//! The names servers and shards go by, each a type of its own so that one is
//! never taken for the other: both are forty hex digits.

use std::fmt::{self, Write as _};
use std::hash::{BuildHasher, Hasher, RandomState};
use std::str::FromStr;

const DIGITS: usize = 40;

/// Not forty hex digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotAnId;

fn parse(text: &str) -> Result<[u8; DIGITS], NotAnId> {
    let digits: [u8; DIGITS] = text.as_bytes().try_into().map_err(|_| NotAnId)?;

    if digits.iter().all(u8::is_ascii_hexdigit) {
        Ok(digits)
    } else {
        Err(NotAnId)
    }
}

/// Digits that no other server is likely to draw.
fn draw() -> [u8; DIGITS] {
    let mut drawn = String::new();

    while drawn.len() < DIGITS {
        // Each state is keyed apart from the system's randomness.
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_usize(drawn.len());
        let _ = write!(drawn, "{:016x}", hasher.finish());
    }

    let mut digits = [0; DIGITS];
    digits.copy_from_slice(&drawn.as_bytes()[..DIGITS]);
    digits
}

macro_rules! id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name([u8; DIGITS]);

        impl $name {
            /// One that no other is likely to have.
            pub fn random() -> Self {
                Self(draw())
            }
        }

        impl FromStr for $name {
            type Err = NotAnId;

            fn from_str(text: &str) -> Result<Self, Self::Err> {
                parse(text).map(Self)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                // Only hex digits are ever put in one.
                f.write_str(str::from_utf8(&self.0).map_err(|_| fmt::Error)?)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(self, f)
            }
        }
    };
}

id! {
    /// One server, for as long as it keeps its file.
    NodeId
}

id! {
    /// A primary and its replicas.
    ShardId
}
