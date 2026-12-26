//! Hash slots, computed the way Valkey Cluster does.

/// Bits in a slot number.
pub const SLOT_BITS: u32 = 14;
/// Number of hash slots, as in Valkey Cluster.
pub const SLOTS: usize = 1 << SLOT_BITS;

/// CRC16/XMODEM of each byte value.
const CRC16: [u16; 256] = {
    let mut table = [0; 256];
    let mut byte = 0;

    while byte < 256 {
        let mut crc = (byte as u16) << 8;
        let mut bit = 0;

        while bit < 8 {
            crc = if crc & 0x8000 == 0 {
                crc << 1
            } else {
                (crc << 1) ^ 0x1021
            };
            bit += 1;
        }

        table[byte] = crc;
        byte += 1;
    }

    table
};

fn crc16(data: &[u8]) -> u16 {
    data.iter().fold(0, |crc, &byte| {
        (crc << 8) ^ CRC16[usize::from((crc >> 8) as u8 ^ byte)]
    })
}

/// The number of a hash slot, always under `SLOTS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Slot(u16);

impl Slot {
    /// Slot 0.
    pub const FIRST: Self = Self(0);

    /// The slot of `key`. Only a non-empty `{tag}` is hashed, if it has one.
    pub fn of(key: &[u8]) -> Self {
        let tag = key.iter().position(|&b| b == b'{').and_then(|open| {
            let rest = &key[open + 1..];
            let close = rest.iter().position(|&b| b == b'}')?;
            (close > 0).then(|| &rest[..close])
        });
        Self(crc16(tag.unwrap_or(key)) % SLOTS as u16)
    }

    /// The slot numbered `n`, wrapping past the last one.
    pub fn wrapping(n: u64) -> Self {
        Self((n % SLOTS as u64) as u16)
    }

    /// The slot after this one, if it is not the last.
    pub fn next(self) -> Option<Self> {
        (usize::from(self.0) + 1 < SLOTS).then(|| Self(self.0 + 1))
    }

    /// Its number.
    pub fn get(self) -> u16 {
        self.0
    }

    /// Where it is in a table of all slots.
    pub fn index(self) -> usize {
        usize::from(self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_cluster_specification() {
        assert_eq!(crc16(b"123456789"), 0x31c3);
        assert_eq!(Slot::of(b"foo").get(), 12182);
        assert_eq!(Slot::of(b"{user1000}.following"), Slot::of(b"user1000"));
        assert_eq!(Slot::of(b"foo{{bar}}zap"), Slot::of(b"{bar"));
        assert_eq!(Slot::of(b"foo{}{bar}").get(), crc16(b"foo{}{bar}") % 16384);
    }
}
