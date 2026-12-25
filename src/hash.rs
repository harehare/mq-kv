//! A fast hash for keys that clients cannot choose, such as command names and
//! connection numbers. Keys of the data need `RandomState`, or a client could
//! pick many that collide.

use std::hash::{BuildHasherDefault, Hasher};

/// For a `HashMap` with trusted keys.
pub type Trusted = BuildHasherDefault<Fnv>;

const PRIME: u64 = 0x0000_0100_0000_01b3;
/// 2^64 divided by the golden ratio, which spreads consecutive numbers.
const GOLDEN: u64 = 0x9e37_79b9_7f4a_7c15;

/// FNV-1a, with a shortcut for numbers.
pub struct Fnv(u64);

impl Default for Fnv {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl Hasher for Fnv {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(PRIME);
        }
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = (self.0 ^ n).wrapping_mul(GOLDEN);
    }

    // The length before a slice.
    fn write_usize(&mut self, n: usize) {
        self.write_u64(n as u64);
    }

    fn finish(&self) -> u64 {
        self.0
    }
}
