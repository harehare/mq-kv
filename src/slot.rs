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

/// Only a non-empty `{tag}` is hashed, if the key has one.
pub fn key_slot(key: &[u8]) -> u16 {
    let tag = key.iter().position(|&b| b == b'{').and_then(|open| {
        let rest = &key[open + 1..];
        let close = rest.iter().position(|&b| b == b'}')?;
        (close > 0).then(|| &rest[..close])
    });
    crc16(tag.unwrap_or(key)) % SLOTS as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_the_cluster_specification() {
        assert_eq!(crc16(b"123456789"), 0x31c3);
        assert_eq!(key_slot(b"foo"), 12182);
        assert_eq!(key_slot(b"{user1000}.following"), key_slot(b"user1000"));
        assert_eq!(key_slot(b"foo{{bar}}zap"), key_slot(b"{bar"));
        assert_eq!(key_slot(b"foo{}{bar}"), crc16(b"foo{}{bar}") % 16384);
    }
}
