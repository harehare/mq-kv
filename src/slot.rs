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

/// How many things each slot holds, kept so that the one of any number can be
/// found at once: a Fenwick tree, as Valkey has it.
#[derive(Debug, Default)]
pub struct SlotCounts {
    /// Made when the first is added. Place `i` holds the sum of the slots from
    /// `i` without its lowest bit up to before `i`; place 0 is not used.
    sums: Vec<u32>,
}

impl SlotCounts {
    fn change(&mut self, slot: Slot, by: impl Fn(&mut u32)) {
        if self.sums.is_empty() {
            self.sums.resize(SLOTS, 0);
        }

        let mut i = slot.index() + 1;

        while let Some(sum) = self.sums.get_mut(i) {
            by(sum);
            i += i.isolate_lowest_one();
        }
    }

    /// Notes one more in `slot`.
    pub fn add(&mut self, slot: Slot) {
        self.change(slot, |sum| *sum = sum.wrapping_add(1));
    }

    /// Notes one fewer in `slot`.
    pub fn take(&mut self, slot: Slot) {
        self.change(slot, |sum| *sum = sum.wrapping_sub(1));
    }

    /// Where the thing number `nth` is, counting from 0 through all slots: its
    /// slot, and its number in there. It must be less than there are.
    pub fn find(&self, nth: usize) -> (Slot, usize) {
        let (mut before, mut rest, mut step) = (0, nth, SLOTS / 2);

        while step > 0 {
            let sum = self.sums.get(before + step).map_or(0, |&n| n as usize);

            if sum <= rest {
                before += step;
                rest -= sum;
            }

            step /= 2;
        }

        (Slot::wrapping(before as u64), rest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_slot_of_any_number_is_found() {
        let mut rng = crate::eviction::Rng::default();
        let (mut counts, mut model) = (SlotCounts::default(), vec![0_usize; SLOTS]);

        for _ in 0..3000 {
            // Also the first and the last slot.
            let slot = Slot::wrapping((rng.draw() % 60).wrapping_sub(30) % SLOTS as u64);

            if rng.draw().is_multiple_of(3) && model[slot.index()] > 0 {
                counts.take(slot);
                model[slot.index()] -= 1;
            } else {
                counts.add(slot);
                model[slot.index()] += 1;
            }
        }

        let all = model
            .iter()
            .enumerate()
            .flat_map(|(slot, &held)| (0..held).map(move |i| (Slot::wrapping(slot as u64), i)));

        for (nth, wanted) in all.enumerate() {
            assert_eq!(counts.find(nth), wanted);
        }
    }

    #[test]
    fn matches_the_cluster_specification() {
        assert_eq!(crc16(b"123456789"), 0x31c3);
        assert_eq!(Slot::of(b"foo").get(), 12182);
        assert_eq!(Slot::of(b"{user1000}.following"), Slot::of(b"user1000"));
        assert_eq!(Slot::of(b"foo{{bar}}zap"), Slot::of(b"{bar"));
        assert_eq!(Slot::of(b"foo{}{bar}").get(), crc16(b"foo{}{bar}") % 16384);
    }
}
