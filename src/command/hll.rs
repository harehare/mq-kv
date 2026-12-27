//! HyperLogLog: how many distinct elements have been added, within about 1%,
//! in at most 12 KiB however many there are. Each element is hashed; some bits pick a
//! register, which keeps the longest run of zeroes seen in the rest. A long run
//! is rare, so it says many elements have come by.
//!
//! Kept in a string laid out as Valkey does it, with the same hash and
//! estimate, so that the counts agree. While few registers are set it is
//! sparse, listing the runs of equal registers; then dense, 6 bits for each.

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
/// Where the cached count is, lowest byte first.
const COUNT: std::ops::Range<usize> = 8..HEADER;
const DENSE: u8 = 0;
const SPARSE: u8 = 1;
/// The longest a sparse sketch gets before it is made dense.
const SPARSE_MAX: usize = 3000;
/// The most a register can hold in a sparse sketch.
const SPARSE_VALUE_MAX: u8 = 32;
/// The most registers one `VAL` of a sparse sketch stands for.
const VALUE_RUN_MAX: usize = 4;
/// The most registers one `ZERO` of a sparse sketch stands for.
const ZERO_RUN_MAX: usize = 64;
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
fn estimate(values: impl Iterator<Item = u8>) -> u64 {
    let mut held = [0u32; 64];
    values.for_each(|v| held[usize::from(v & REGISTER_MAX)] += 1);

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

/// The registers of a dense sketch in order, four from every three bytes.
fn unpack(dense: &[u8]) -> impl Iterator<Item = u8> {
    dense.as_chunks::<3>().0.iter().flat_map(|&[a, b, c]| {
        let four = u32::from_le_bytes([a, b, c, 0]);
        [0, 6, 12, 18].map(|shift| (four >> shift) as u8 & REGISTER_MAX)
    })
}

/// The registers that are not zero, in order, with what they hold.
type Set = Vec<(usize, u8)>;

/// Raises a register to `run`. True if it was lower.
fn raise_in(set: &mut Set, index: usize, run: u8) -> bool {
    match set.binary_search_by_key(&index, |&(at, _)| at) {
        Ok(found) if set[found].1 >= run => false,
        Ok(found) => {
            set[found].1 = run;
            true
        }
        Err(at) => {
            set.insert(at, (index, run));
            true
        }
    }
}

/// Reads the runs of a sparse sketch, which must cover every register.
fn runs(mut bytes: &[u8]) -> Option<Set> {
    let mut set = Set::new();
    let mut index = 0;

    while let [first, rest @ ..] = bytes {
        let low = usize::from(first & 0x3f);
        bytes = rest;

        match first >> 6 {
            // ZERO: 00xxxxxx.
            0 => index += low + 1,
            // XZERO: 01xxxxxx yyyyyyyy.
            1 => {
                let [second, rest @ ..] = bytes else {
                    return None;
                };
                bytes = rest;
                index += (low << 8 | usize::from(*second)) + 1;
            }
            // VAL: 1vvvvvxx.
            _ => {
                let value = (first >> 2 & 0x1f) + 1;
                let length = usize::from(first & 0x03) + 1;
                set.extend((index..index + length).map(|at| (at, value)));
                index += length;
            }
        }

        if index > REGISTERS {
            return None;
        }
    }

    (index == REGISTERS).then_some(set)
}

fn header(form: u8) -> Vec<u8> {
    let mut sketch = vec![0; HEADER];
    sketch[..4].copy_from_slice(b"HYLL");
    sketch[4] = form;
    sketch[HEADER - 1] = NO_COUNT;
    sketch
}

/// Appends a run of `length` zero registers.
fn push_zeroes(sketch: &mut Vec<u8>, length: usize) {
    match length {
        0 => {}
        1..=ZERO_RUN_MAX => sketch.push((length - 1) as u8),
        _ => sketch.extend_from_slice(&(0x4000 | (length - 1) as u16).to_be_bytes()),
    }
}

/// The sparse sketch of `set`, unless it is too much for one.
fn sparse(set: &[(usize, u8)]) -> Option<Vec<u8>> {
    let mut sketch = header(SPARSE);
    let mut next = 0;
    let neighbours = |a: &(usize, u8), b: &(usize, u8)| a.0 + 1 == b.0 && a.1 == b.1;

    for equal in set.chunk_by(neighbours) {
        for run in equal.chunks(VALUE_RUN_MAX) {
            let (at, value) = run[0];

            if value > SPARSE_VALUE_MAX {
                return None;
            }

            push_zeroes(&mut sketch, at - next);
            sketch.push(0x80 | (value - 1) << 2 | (run.len() - 1) as u8);
            next = at + run.len();
        }
    }

    push_zeroes(&mut sketch, REGISTERS - next);
    (sketch.len() <= SPARSE_MAX).then_some(sketch)
}

/// The dense sketch of every register's value.
fn dense(values: &[u8]) -> Vec<u8> {
    let mut sketch = header(DENSE);
    sketch.reserve_exact(BYTES - HEADER);

    for four in values.as_chunks::<4>().0 {
        let packed = four
            .iter()
            .rev()
            .fold(0u32, |all, &v| all << REGISTER_BITS | u32::from(v));
        sketch.extend_from_slice(&packed.to_le_bytes()[..3]);
    }

    sketch
}

/// Every register's value, of which `set` are those that are not zero.
fn spread(set: &[(usize, u8)]) -> Vec<u8> {
    let mut values = vec![0; REGISTERS];
    set.iter().for_each(|&(at, value)| values[at] = value);
    values
}

/// A sketch as it is read.
enum Sketch<'a> {
    Dense(&'a [u8]),
    Sparse(Set),
}

/// The header and the registers of `value`, if it looks like a sketch.
fn parts(value: &[u8]) -> std::result::Result<(&[u8; HEADER], &[u8]), Error> {
    value
        .split_first_chunk::<HEADER>()
        .filter(|(header, _)| header.starts_with(b"HYLL"))
        .filter(|(header, _)| match header[4] {
            DENSE => value.len() == BYTES,
            form => form == SPARSE,
        })
        .ok_or(Error::Other(
            "WRONGTYPE Key is not a valid HyperLogLog string value.",
        ))
}

/// What `value` holds, if it is a sketch.
fn sketch(value: &[u8]) -> std::result::Result<Sketch<'_>, Error> {
    let (header, registers) = parts(value)?;

    if header[4] == DENSE {
        return Ok(Sketch::Dense(registers));
    }

    runs(registers)
        .map(Sketch::Sparse)
        .ok_or(Error::Other("INVALIDOBJ Corrupted HLL object detected"))
}

/// The count kept in a header, unless a register has changed since.
fn cached(header: &[u8; HEADER]) -> Option<u64> {
    let (_, count) = header.split_last_chunk::<8>()?;
    (count[7] & NO_COUNT == 0).then(|| u64::from_le_bytes(*count))
}

/// `PFCOUNT` of one key. The count is kept in the sketch for the next time.
/// That is not a change to tell others of: they can work it out themselves.
fn count(ctx: &mut Context, key: &[u8]) -> std::result::Result<u64, Error> {
    let Some(value) = typed!(ctx, key, Str) else {
        return Ok(0);
    };

    if let Some(count) = cached(parts(value)?.0) {
        return Ok(count);
    }

    let count = match sketch(value)? {
        Sketch::Dense(registers) => estimate(unpack(registers)),
        Sketch::Sparse(set) => {
            let zeroes = std::iter::repeat_n(0, REGISTERS - set.len());
            estimate(set.into_iter().map(|(_, value)| value).chain(zeroes))
        }
    };
    value.edit(|bytes| bytes[COUNT].copy_from_slice(&count.to_le_bytes()));
    Ok(count)
}

/// The sketch in `key`, if the key is there.
fn read<'a>(ctx: &'a mut Context, key: &[u8]) -> std::result::Result<Option<Sketch<'a>>, Error> {
    typed!(ctx, key, Str).map(|value| sketch(value)).transpose()
}

/// The largest of each register over the sketches in `keys`, and whether any
/// of them is dense.
fn union(ctx: &mut Context, keys: &[Bytes]) -> std::result::Result<(Vec<u8>, bool), Error> {
    let mut all = vec![0; REGISTERS];
    let mut any_dense = false;

    for key in keys {
        match read(ctx, key)? {
            None => {}
            Some(Sketch::Sparse(set)) => set
                .into_iter()
                .for_each(|(at, value)| all[at] = all[at].max(value)),
            Some(Sketch::Dense(registers)) => {
                any_dense = true;
                all.iter_mut()
                    .zip(unpack(registers))
                    .for_each(|(held, value)| *held = (*held).max(value));
            }
        }
    }

    Ok((all, any_dense))
}

/// Makes `sketch` the value of `key`, keeping its expiry. The old count stays,
/// marked as not to be used, as Valkey has it.
fn write(ctx: &mut Context, key: &[u8], mut sketch: Vec<u8>) -> std::result::Result<(), Error> {
    typed_or_insert!(ctx, key, Str).edit(|bytes| {
        if let Some(old) = bytes.get(COUNT) {
            sketch[COUNT].copy_from_slice(old);
            sketch[HEADER - 1] |= NO_COUNT;
        }

        *bytes = sketch;
    });
    Ok(())
}

/// `PFADD`. True if the sketch is new or one of its registers rose.
fn add(ctx: &mut Context, key: &[u8], elements: &[Bytes]) -> std::result::Result<bool, Error> {
    let places = elements.iter().map(|element| place(element));
    let (mut set, held) = match read(ctx, key)? {
        None => (Set::new(), false),
        Some(Sketch::Sparse(set)) => (set, true),
        // Changed where it is, without reading all of it.
        Some(Sketch::Dense(_)) => {
            let mut changed = false;
            typed_or_insert!(ctx, key, Str).edit(|bytes| {
                for (index, run) in places {
                    changed |= raise(&mut bytes[HEADER..], index, run);
                }

                if changed {
                    bytes[HEADER - 1] |= NO_COUNT;
                }
            });
            return Ok(changed);
        }
    };
    let mut changed = !held;

    for (index, run) in places {
        changed |= raise_in(&mut set, index, run);
    }

    if changed {
        let sketch = sparse(&set).unwrap_or_else(|| dense(&spread(&set)));
        write(ctx, key, sketch)?;
    }

    Ok(changed)
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: HllCmd, args: &[Bytes]) -> Result {
    match (command, args) {
        (HllCmd::Pfadd, [_, key, elements @ ..]) => {
            let changed = add(ctx, key, elements)?;

            if changed {
                ctx.record(args);
            }

            Ok(Reply::Int(changed.into()))
        }
        (HllCmd::Pfcount, [_, key]) => count(ctx, key).map(Reply::count),
        (HllCmd::Pfcount, [_, keys @ ..]) if !keys.is_empty() => {
            let (all, _) = union(ctx, keys)?;
            Ok(Reply::count(estimate(all.into_iter())))
        }
        (HllCmd::Pfmerge, [_, to, ..]) => {
            // The destination counts among what is merged.
            let (all, any_dense) = union(ctx, &args[1..])?;
            // It has been counted there.
            ctx.db.lookups.counting = false;
            let set: Set = all
                .iter()
                .copied()
                .enumerate()
                .filter(|&(_, value)| value > 0)
                .collect();
            let merged = (!any_dense).then(|| sparse(&set)).flatten();
            write(ctx, to, merged.unwrap_or_else(|| dense(&all)))?;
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

        let values: Vec<u8> = unpack(&registers).collect();
        assert_eq!(dense(&values)[HEADER..], registers);

        for (i, &value) in values.iter().enumerate() {
            assert_eq!(value, (i % 51) as u8 + 1);
            assert!(!raise(&mut registers, i, 1));
        }
    }

    #[test]
    fn the_estimate_is_close() {
        let mut registers = vec![0; BYTES - HEADER];
        assert_eq!(estimate(unpack(&registers)), 0);

        for n in 1..=200_000u32 {
            let (index, run) = place(&n.to_le_bytes());
            raise(&mut registers, index, run);

            if [10, 1000, 200_000].contains(&n) {
                let count = estimate(unpack(&registers));
                let error = (count as f64 / f64::from(n) - 1.0).abs();
                assert!(error < 0.03, "{n}: {count}");
            }
        }
    }

    #[test]
    fn a_sparse_sketch_reads_as_it_was_written() {
        let mut set = Set::new();
        let empty = sparse(&set).unwrap();
        assert_eq!(empty[HEADER..], [0x7f, 0xff]);
        let mut state = 3usize;

        for _ in 0..2500 {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            let at = (state >> 8) % REGISTERS;
            let value = (state % 3) as u8 + 1;

            // Runs, so that equal neighbours are met.
            (at..(at + state % 11).min(REGISTERS)).for_each(|i| {
                raise_in(&mut set, i, value);
            });

            if let Some(sketch) = sparse(&set) {
                assert!(sketch.len() <= SPARSE_MAX);
                assert_eq!(runs(&sketch[HEADER..]), Some(set.clone()));
            }
        }

        let size = sparse(&set).map(|sketch| sketch.len());
        assert_eq!(size, None, "{} registers", set.len());
        assert_eq!(sparse(&[(0, SPARSE_VALUE_MAX + 1)]), None);
        assert_eq!(runs(&[0x7f]), None);
        assert_eq!(runs(&[0x00]), None);
    }
}
