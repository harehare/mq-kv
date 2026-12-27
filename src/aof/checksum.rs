//! Checksums between the commands of a log, so that a value that was damaged is
//! noticed even if it can still be read.

use crc32fast::Hasher;

use crate::resp;

/// Stands before a checksum, like the name of a command.
pub(super) const NAME: &[u8] = b"CHECKSUM";

/// Bytes after which the next checksum comes. One takes 32.
const EVERY: u64 = 4096;

/// The checksum of a file so far. As it is of all of it, a part that is missing or
/// there twice shows too.
#[derive(Debug, Clone, Default)]
pub struct Checksum {
    sum: Hasher,
    /// Bytes since the last that was written.
    bare: u64,
}

impl Checksum {
    /// Takes in bytes of the file.
    pub(super) fn add(&mut self, bytes: &[u8]) {
        self.sum.update(bytes);
        self.bare += bytes.len() as u64;
    }

    /// Takes in whole `commands`, and adds a checksum to them if one is due.
    pub(crate) fn cover(&mut self, commands: &mut Vec<u8>) {
        self.add(commands);

        if self.bare >= EVERY {
            self.seal(commands);
        }
    }

    /// Adds a checksum to `out`, unless nothing came since the last.
    pub(crate) fn seal(&mut self, out: &mut Vec<u8>) {
        if self.bare == 0 {
            return;
        }

        let start = out.len();
        resp::encode_command(&[NAME.to_vec(), self.told()], out);
        self.add(&out[start..]);
        self.bare = 0;
    }

    /// Whether bytes came since the last one.
    pub(super) fn is_bare(&self) -> bool {
        self.bare > 0
    }

    /// Whether `told` is the checksum of what was taken in.
    pub(super) fn is(&self, told: &[u8]) -> bool {
        self.told() == told
    }

    /// Takes `told` for the checksum so far. `false` if it is not one.
    pub(super) fn go_on_from(&mut self, told: &[u8]) -> bool {
        let sum = std::str::from_utf8(told).ok();
        let sum = sum.and_then(|told| u32::from_str_radix(told, 16).ok());

        if let Some(sum) = sum {
            self.sum = Hasher::new_with_initial(sum);
        }

        sum.is_some()
    }

    /// Notes that one has been read, which `add` took in.
    pub(super) fn was_sealed(&mut self) {
        self.bare = 0;
    }

    fn told(&self) -> Vec<u8> {
        format!("{:08x}", self.sum.clone().finalize()).into_bytes()
    }
}
