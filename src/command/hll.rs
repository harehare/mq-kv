//! HyperLogLog: how many distinct elements have been added, within about 1%,
//! in 12 KiB however many there are. Each element is hashed; some bits pick a
//! register, which keeps the longest run of zeroes seen in the rest. A long run
//! is rare, so it says many elements have come by.
//!
//! Kept in a string laid out as Valkey's dense form, with the same hash and
//! estimate, so that the counts agree.

use super::table::HllCmd;
use super::{Context, Error, Result, typed, typed_or_insert};
use crate::db::Bytes;
use crate::resp::Reply;

/// Bits of the hash that pick the register.
const INDEX_BITS: u32 = 14;
const REGISTERS: usize = 1 << INDEX_BITS;
/// Bits of the hash left to count zeroes in.
const RUN_BITS: u32 = 64 - INDEX_BITS;
const REGISTER_BITS: usize = 6;
const REGISTER_MAX: u8 = (1 << REGISTER_BITS) - 1;

/// `HYLL`, the form, three unused bytes and a cached count.
const HEADER: usize = 16;
const DENSE: u8 = 0;
/// In the last byte of the cached count: it is not to be used.
const NO_COUNT: u8 = 0x80;
const BYTES: usize = HEADER + (REGISTERS * REGISTER_BITS).div_ceil(8);

/// MurmurHash64A.
fn hash(data: &[u8]) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const R: u32 = 47;
    let mut h = 0xadc8_3b19 ^ (data.len() as u64).wrapping_mul(M);
    let (words, tail) = data.as_chunks::<8>();

    for word in words {
        let mut k = u64::from_le_bytes(*word).wrapping_mul(M);
        k ^= k >> R;
        h = (h ^ k.wrapping_mul(M)).wrapping_mul(M);
    }

    if !tail.is_empty() {
        let mut last = [0; 8];
        last[..tail.len()].copy_from_slice(tail);
        h = (h ^ u64::from_le_bytes(last)).wrapping_mul(M);
    }

    h ^= h >> R;
    h = h.wrapping_mul(M);
    h ^ (h >> R)
}

/// The register an element goes to, and the run it shows there.
fn place(element: &[u8]) -> (usize, u8) {
    let hash = hash(element);
    let index = hash as usize % REGISTERS;
    // The bit set here ends the longest run there can be.
    let rest = (hash >> INDEX_BITS) | (1 << RUN_BITS);
    (index, rest.trailing_zeros() as u8 + 1)
}

/// The registers of a sketch, six bits each, lowest first.
fn get(registers: &[u8], index: usize) -> u8 {
    let (byte, bit) = (index * REGISTER_BITS / 8, index * REGISTER_BITS % 8);
    let pair =
        u16::from(registers[byte]) | u16::from(registers.get(byte + 1).copied().unwrap_or(0)) << 8;
    (pair >> bit) as u8 & REGISTER_MAX
}

/// Raises a register to `run`. True if it was lower.
fn raise(registers: &mut [u8], index: usize, run: u8) -> bool {
    if get(registers, index) >= run {
        return false;
    }

    let (byte, bit) = (index * REGISTER_BITS / 8, index * REGISTER_BITS % 8);
    let mask = u16::from(REGISTER_MAX) << bit;
    let value = u16::from(run) << bit;

    for (offset, (mask, value)) in mask
        .to_le_bytes()
        .into_iter()
        .zip(value.to_le_bytes())
        .enumerate()
    {
        if let Some(target) = registers.get_mut(byte + offset) {
            *target = (*target & !mask) | value;
        }
    }

    true
}

/// The estimate of Ertl, "New cardinality estimation algorithms for
/// HyperLogLog sketches".
fn estimate(registers: &[u8]) -> u64 {
    let mut held = [0u32; 64];
    (0..REGISTERS).for_each(|i| held[usize::from(get(registers, i))] += 1);

    let m = REGISTERS as f64;
    let top = RUN_BITS as usize + 1;
    let mut z = m * tau((m - f64::from(held[top])) / m);

    for &count in held[1..top].iter().rev() {
        z = (z + f64::from(count)) * 0.5;
    }

    z += m * sigma(f64::from(held[0]) / m);
    (std::f64::consts::LN_2.recip() / 2.0 * m * m / z).round() as u64
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }

    let (mut y, mut z) = (1.0, x);

    loop {
        x *= x;
        let before = z;
        z += x * y;
        y += y;

        if before == z {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }

    let (mut y, mut z) = (1.0, 1.0 - x);

    loop {
        x = x.sqrt();
        let before = z;
        y *= 0.5;
        z -= (1.0 - x).powi(2) * y;

        if before == z {
            return z / 3.0;
        }
    }
}

/// A sketch with nothing added.
fn empty() -> Vec<u8> {
    let mut sketch = vec![0; BYTES];
    sketch[..4].copy_from_slice(b"HYLL");
    sketch[4] = DENSE;
    sketch[HEADER - 1] = NO_COUNT;
    sketch
}

/// The registers in `value`, if it is a sketch.
fn registers(value: &[u8]) -> std::result::Result<&[u8], Error> {
    if value.len() == BYTES && value.starts_with(b"HYLL") && value[4] == DENSE {
        Ok(&value[HEADER..])
    } else {
        Err(Error::Other(
            "WRONGTYPE Key is not a valid HyperLogLog string value.",
        ))
    }
}

/// The largest of each register over the sketches in `keys`.
fn union(ctx: &mut Context, keys: &[Bytes]) -> std::result::Result<Vec<u8>, Error> {
    let mut all = empty();

    for key in keys {
        let Some(value) = typed!(ctx, key, Str) else {
            continue;
        };
        let from = registers(value)?;

        for index in 0..REGISTERS {
            raise(&mut all[HEADER..], index, get(from, index));
        }
    }

    Ok(all)
}

/// Puts `change` to the sketch in `key`, which is made if it is not there.
/// Replies whether it was new or a register rose.
fn update(
    ctx: &mut Context,
    key: &[u8],
    change: impl FnOnce(&mut [u8]) -> bool,
) -> std::result::Result<bool, Error> {
    let held = match typed!(ctx, key, Str) {
        Some(value) => registers(value).map(|_| true)?,
        None => false,
    };
    let value = typed_or_insert!(ctx, key, Str);
    let mut changed = !held;
    value.edit(|bytes| {
        if !held {
            *bytes = empty();
        }

        changed |= change(&mut bytes[HEADER..]);
    });
    Ok(changed)
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: HllCmd, args: &[Bytes]) -> Result {
    match (command, args) {
        (HllCmd::Pfadd, [_, key, elements @ ..]) => {
            let changed = update(ctx, key, |registers| {
                elements.iter().fold(false, |changed, element| {
                    let (index, run) = place(element);
                    raise(registers, index, run) | changed
                })
            })?;

            if changed {
                ctx.record(args);
            }

            Ok(Reply::Int(changed.into()))
        }
        (HllCmd::Pfcount, [_, keys @ ..]) if !keys.is_empty() => {
            let all = union(ctx, keys)?;
            Ok(Reply::count(estimate(&all[HEADER..])))
        }
        (HllCmd::Pfmerge, [_, to, ..]) => {
            // The destination counts among what is merged.
            let all = union(ctx, &args[1..])?;
            let from = &all[HEADER..];
            update(ctx, to, |registers| {
                (0..REGISTERS).fold(false, |changed, i| {
                    raise(registers, i, get(from, i)) | changed
                })
            })?;
            ctx.record(args);
            Ok(Reply::ok())
        }
        _ => Err(Error::Arity),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_register_holds_what_is_put_in_it() {
        let mut registers = vec![0; BYTES - HEADER];

        for i in 0..REGISTERS {
            assert!(raise(&mut registers, i, (i % 51) as u8 + 1));
        }

        for i in 0..REGISTERS {
            assert_eq!(get(&registers, i), (i % 51) as u8 + 1);
            assert!(!raise(&mut registers, i, 1));
        }
    }

    #[test]
    fn the_estimate_is_close() {
        let mut registers = vec![0; BYTES - HEADER];
        assert_eq!(estimate(&registers), 0);

        for n in 1..=200_000u32 {
            let (index, run) = place(&n.to_le_bytes());
            raise(&mut registers, index, run);

            if [10, 1000, 200_000].contains(&n) {
                let error = (estimate(&registers) as f64 / f64::from(n) - 1.0).abs();
                assert!(error < 0.03, "{n}: {}", estimate(&registers));
            }
        }
    }
}
