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
/// The most elements that are added to a sparse sketch one by one, each looking
/// for its place, and not by reading and writing all of it once.
const FEW: usize = 8;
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

/// How many registers hold each value.
type Tally = [u32; 64];

/// Counts registers in four tallies at once, as one that is raised again right
/// away has to wait for the last time.
fn tally(values: &[u8; REGISTERS]) -> Tally {
    let mut four = [[0u32; 64]; 4];

    for group in values.as_chunks::<4>().0 {
        for (tally, value) in four.iter_mut().zip(group) {
            tally[usize::from(value & REGISTER_MAX)] += 1;
        }
    }

    std::array::from_fn(|value| four.iter().map(|tally| tally[value]).sum())
}

/// The estimate of Ertl, "New cardinality estimation algorithms for
/// HyperLogLog sketches".
fn estimate(held: &Tally) -> u64 {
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

/// Raises each of `values` to that in a dense sketch. Only made of steps on
/// single bytes, so that the compiler takes many at once.
fn raise_all(values: &mut [u8; REGISTERS], dense: &[u8]) {
    let threes = dense.as_chunks::<3>().0;

    for (four, &[a, b, c]) in values.as_chunks_mut::<4>().0.iter_mut().zip(threes) {
        four[0] = four[0].max(a & REGISTER_MAX);
        four[1] = four[1].max((a >> 6 | b << 2) & REGISTER_MAX);
        four[2] = four[2].max((b >> 4 | c << 4) & REGISTER_MAX);
        four[3] = four[3].max(c >> 2);
    }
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

/// Equal registers next to each other.
#[derive(Clone, Copy)]
struct Run {
    value: u8,
    length: usize,
}

/// Takes the first run off a sparse sketch. `None` if it is cut short.
fn next_run(bytes: &mut &[u8]) -> Option<Run> {
    let (&first, rest) = bytes.split_first()?;
    let low = usize::from(first & 0x3f);
    *bytes = rest;

    Some(match first >> 6 {
        // ZERO: 00xxxxxx.
        0 => Run {
            value: 0,
            length: low + 1,
        },
        // XZERO: 01xxxxxx yyyyyyyy.
        1 => {
            let (&second, rest) = bytes.split_first()?;
            *bytes = rest;
            Run {
                value: 0,
                length: (low << 8 | usize::from(second)) + 1,
            }
        }
        // VAL: 1vvvvvxx.
        _ => Run {
            value: (first >> 2 & 0x1f) + 1,
            length: usize::from(first & 0x03) + 1,
        },
    })
}

/// Shows `visit` the runs of a sparse sketch and where they start. `None` if
/// they do not cover every register once.
fn runs(mut bytes: &[u8], mut visit: impl FnMut(usize, Run)) -> Option<()> {
    let mut index = 0;

    while !bytes.is_empty() {
        let run = next_run(&mut bytes)?;

        if index + run.length > REGISTERS {
            return None;
        }

        visit(index, run);
        index += run.length;
    }

    (index == REGISTERS).then_some(())
}

/// The registers of a sparse sketch that are not zero.
fn read_set(bytes: &[u8]) -> Option<Set> {
    let mut set = Set::new();
    runs(bytes, |at, run| {
        if run.value > 0 {
            set.extend((at..at + run.length).map(|at| (at, run.value)));
        }
    })?;
    Some(set)
}

/// What came of raising a register of a sparse sketch.
#[derive(Debug, PartialEq)]
enum Raised {
    /// It was no lower.
    Not,
    /// The sketch has changed.
    Yes,
    /// It is too much for a sparse sketch, which is as it was.
    TooMuch,
}

/// Equal registers next to each other, however many runs they are written as.
#[derive(Clone, Copy, Default)]
struct Stretch {
    /// Where it is among the bytes.
    from: usize,
    to: usize,
    value: u8,
    length: usize,
}

/// The stretch written at `from`, if anything is.
fn stretch(bytes: &[u8], from: usize) -> Option<Option<Stretch>> {
    let mut rest = &bytes[from..];

    if rest.is_empty() {
        return Some(None);
    }

    let Run { value, mut length } = next_run(&mut rest)?;
    let mut to = bytes.len() - rest.len();

    while !rest.is_empty() {
        let run = next_run(&mut rest)?;

        if run.value != value {
            break;
        }

        length += run.length;
        to = bytes.len() - rest.len();
    }

    Some(Some(Stretch {
        from,
        to,
        value,
        length,
    }))
}

/// Raises one register where it is written. Only its stretch and the two beside
/// it can change. `None` if the sketch is broken.
fn raise_sparse(sketch: &mut Vec<u8>, index: usize, run: u8) -> Option<Raised> {
    let bytes = &sketch[HEADER..];
    let mut rest = bytes;
    let mut before = Stretch::default();
    let mut here = Stretch::default();
    let mut start = 0;

    let after = loop {
        let from = bytes.len() - rest.len();

        if rest.is_empty() {
            break None;
        }

        let Run { value, length } = next_run(&mut rest)?;
        let to = bytes.len() - rest.len();

        if value == here.value {
            here.length += length;
            here.to = to;
        } else if index < start + here.length {
            break stretch(bytes, from)?;
        } else {
            start += here.length;
            before = here;
            here = Stretch {
                from,
                to,
                value,
                length,
            };
        }
    };

    if index >= start + here.length || start + here.length > REGISTERS {
        return None;
    }

    if here.value >= run {
        return Some(Raised::Not);
    }

    if run > SPARSE_VALUE_MAX {
        return Some(Raised::TooMuch);
    }

    let after = after.unwrap_or(Stretch {
        from: here.to,
        to: here.to,
        ..Stretch::default()
    });
    let left = index - start;
    let mut new = Vec::with_capacity(16);
    let mut open = Run {
        value: before.value,
        length: before.length,
    };

    for (value, length) in [
        (here.value, left),
        (run, 1),
        (here.value, here.length - left - 1),
        (after.value, after.length),
    ] {
        if length > 0 && value != open.value {
            push_run(&mut new, open);
            open = Run { value, length };
        } else {
            open.length += length;
        }
    }

    if open.length > REGISTERS {
        return None;
    }

    push_run(&mut new, open);
    let (from, to) = (before.from, after.to);

    if sketch.len() - (to - from) + new.len() > SPARSE_MAX {
        return Some(Raised::TooMuch);
    }

    sketch.splice(HEADER + from..HEADER + to, new);
    Some(Raised::Yes)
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

/// Appends registers that all hold the same.
fn push_run(sketch: &mut Vec<u8>, Run { value, mut length }: Run) {
    if value == 0 {
        return push_zeroes(sketch, length);
    }

    while length > 0 {
        let now = length.min(VALUE_RUN_MAX);
        sketch.push(0x80 | (value - 1) << 2 | (now - 1) as u8);
        length -= now;
    }
}

/// The sparse sketch of `set`, unless it is too much for one.
fn sparse(set: &[(usize, u8)]) -> Option<Vec<u8>> {
    let mut sketch = header(SPARSE);
    let mut next = 0;
    let neighbours = |a: &(usize, u8), b: &(usize, u8)| a.0 + 1 == b.0 && a.1 == b.1;

    for equal in set.chunk_by(neighbours) {
        let (at, value) = equal[0];

        if value > SPARSE_VALUE_MAX {
            return None;
        }

        push_zeroes(&mut sketch, at - next);
        let length = equal.len();
        push_run(&mut sketch, Run { value, length });
        next = at + length;
    }

    push_zeroes(&mut sketch, REGISTERS - next);
    (sketch.len() <= SPARSE_MAX).then_some(sketch)
}

/// The dense sketch of every register's value.
fn dense(values: &[u8; REGISTERS]) -> Vec<u8> {
    let mut sketch = header(DENSE);
    sketch.resize(BYTES, 0);
    let threes = sketch[HEADER..].as_chunks_mut::<3>().0;

    for (three, &[a, b, c, d]) in threes.iter_mut().zip(values.as_chunks::<4>().0) {
        *three = [a | b << 6, b >> 2 | c << 4, c >> 4 | d << 2];
    }

    sketch
}

/// Every register's value, of which `set` are those that are not zero.
fn spread(set: &[(usize, u8)]) -> [u8; REGISTERS] {
    let mut values = [0; REGISTERS];
    set.iter().for_each(|&(at, value)| values[at] = value);
    values
}

/// For a sparse sketch whose runs do not add up.
const BROKEN: Error = Error::Other("INVALIDOBJ Corrupted HLL object detected");

/// A sketch as it is read.
enum Sketch<'a> {
    Dense(&'a [u8]),
    /// Its runs, which may be broken.
    Sparse(&'a [u8]),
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

    Ok(if header[4] == DENSE {
        Sketch::Dense(registers)
    } else {
        Sketch::Sparse(registers)
    })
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

    let held = match sketch(value)? {
        Sketch::Dense(registers) => {
            let mut all = [0; REGISTERS];
            raise_all(&mut all, registers);
            tally(&all)
        }
        Sketch::Sparse(bytes) => {
            let mut held = [0; 64];
            runs(bytes, |_, run| {
                held[usize::from(run.value)] += run.length as u32;
            })
            .ok_or(BROKEN)?;
            held
        }
    };
    let count = estimate(&held);
    value.edit(|bytes| bytes[COUNT].copy_from_slice(&count.to_le_bytes()));
    Ok(count)
}

/// The sketch in `key`, if the key is there.
fn read<'a>(ctx: &'a mut Context, key: &[u8]) -> std::result::Result<Option<Sketch<'a>>, Error> {
    typed!(ctx, key, Str).map(|value| sketch(value)).transpose()
}

/// The largest of each register over the sketches in `keys`, and whether any
/// of them is dense.
fn union(ctx: &mut Context, keys: &[Bytes]) -> std::result::Result<([u8; REGISTERS], bool), Error> {
    let mut all = [0; REGISTERS];
    let mut any_dense = false;

    for key in keys {
        match read(ctx, key)? {
            None => {}
            Some(Sketch::Sparse(bytes)) => runs(bytes, |at, run| {
                if run.value > 0 {
                    all[at..at + run.length]
                        .iter_mut()
                        .for_each(|held| *held = run.value.max(*held));
                }
            })
            .ok_or(BROKEN)?,
            Some(Sketch::Dense(registers)) => {
                any_dense = true;
                raise_all(&mut all, registers);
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
    let mut places = elements.iter().map(|element| place(element));
    let is_sparse = match read(ctx, key)? {
        None => {
            let mut set = Set::new();
            places.for_each(|(index, run)| {
                raise_in(&mut set, index, run);
            });
            write_set(ctx, key, &set)?;
            return Ok(true);
        }
        Some(sketch) => matches!(sketch, Sketch::Sparse(_)),
    };
    let mut changed = false;

    if is_sparse {
        // What is still to be added once it is too much for a sparse sketch.
        let mut left = None;

        if elements.len() <= FEW {
            let mut broken = false;
            typed_or_insert!(ctx, key, Str).edit(|bytes| {
                for (index, run) in places.by_ref() {
                    match raise_sparse(bytes, index, run) {
                        None => broken = true,
                        Some(Raised::Not) => {}
                        Some(Raised::Yes) => changed = true,
                        Some(Raised::TooMuch) => left = Some((index, run)),
                    }

                    if broken || left.is_some() {
                        break;
                    }
                }

                if changed {
                    bytes[HEADER - 1] |= NO_COUNT;
                }
            });

            if broken {
                return Err(BROKEN);
            }

            if left.is_none() {
                return Ok(changed);
            }
        }

        let Some(Sketch::Sparse(bytes)) = read(ctx, key)? else {
            return Ok(changed);
        };
        let mut set = read_set(bytes).ok_or(BROKEN)?;

        for (index, run) in left.into_iter().chain(places) {
            changed |= raise_in(&mut set, index, run);
        }

        if changed {
            write_set(ctx, key, &set)?;
        }

        return Ok(changed);
    }

    // Changed where it is, without reading all of it.
    typed_or_insert!(ctx, key, Str).edit(|bytes| {
        for (index, run) in places {
            changed |= raise(&mut bytes[HEADER..], index, run);
        }

        if changed {
            bytes[HEADER - 1] |= NO_COUNT;
        }
    });
    Ok(changed)
}

/// Makes a sketch of `set` the value of `key`: sparse, unless that is too much.
fn write_set(ctx: &mut Context, key: &[u8], set: &Set) -> std::result::Result<(), Error> {
    let sketch = sparse(set).unwrap_or_else(|| dense(&spread(set)));
    write(ctx, key, sketch)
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
            Ok(Reply::count(estimate(&tally(&all))))
        }
        (HllCmd::Pfmerge, [_, to, ..]) => {
            // The destination counts among what is merged.
            let (all, any_dense) = union(ctx, &args[1..])?;
            // It has been counted there.
            ctx.db.lookups.counting = false;
            let merged = if any_dense {
                None
            } else {
                let held = all.iter().copied().enumerate();
                sparse(&held.filter(|&(_, value)| value > 0).collect::<Set>())
            };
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

        let mut values = [0; REGISTERS];
        raise_all(&mut values, &registers);
        assert_eq!(dense(&values)[HEADER..], registers);

        for (i, &value) in values.iter().enumerate() {
            assert_eq!(value, (i % 51) as u8 + 1);
            assert!(!raise(&mut registers, i, 1));
        }
    }

    #[test]
    fn the_estimate_is_close() {
        let mut registers = vec![0; BYTES - HEADER];
        let count = |registers: &[u8]| {
            let mut values = [0; REGISTERS];
            raise_all(&mut values, registers);
            estimate(&tally(&values))
        };
        assert_eq!(count(&registers), 0);

        for n in 1..=200_000u32 {
            let (index, run) = place(&n.to_le_bytes());
            raise(&mut registers, index, run);

            if [10, 1000, 200_000].contains(&n) {
                let count = count(&registers);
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
                assert_eq!(read_set(&sketch[HEADER..]), Some(set.clone()));
            }
        }

        let size = sparse(&set).map(|sketch| sketch.len());
        assert_eq!(size, None, "{} registers", set.len());
        assert_eq!(sparse(&[(0, SPARSE_VALUE_MAX + 1)]), None);
        assert_eq!(read_set(&[0x7f]), None);
        assert_eq!(read_set(&[0x00]), None);
    }

    #[test]
    fn raising_one_register_writes_what_writing_all_does() {
        for spread_over in [40, 700, REGISTERS] {
            let mut set = Set::new();
            let mut sketch = sparse(&set).unwrap();
            let mut state = 7usize;

            for step in 0..4000 {
                state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                let at = (state >> 9) % spread_over;
                // Both ends are met as well.
                let at = if state.is_multiple_of(5) {
                    REGISTERS - 1 - at
                } else {
                    at
                };
                let value = ((state >> 24) % 35) as u8 / 8 + 1;
                let before = sketch.clone();
                let raised = raise_sparse(&mut sketch, at, value).unwrap();
                assert_eq!(raised != Raised::Not, raise_in(&mut set, at, value));

                if raised == Raised::TooMuch {
                    assert_eq!((sparse(&set), sketch), (None, before));
                    break;
                }

                // Writing all of it takes long.
                if step < 200 || step % 32 == 0 {
                    assert_eq!(sparse(&set).as_ref(), Some(&sketch));
                }
            }
        }
    }

    #[test]
    fn a_broken_sketch_is_told_and_not_followed() {
        let broken: [&[u8]; 6] = [
            &[],
            &[0x7f],
            &[0x00],
            &[0x80, 0x7f, 0xff],
            &[0x7f, 0xff, 0x7f, 0xff],
            &[0x7f, 0xff, 0x80],
        ];

        for bytes in broken {
            assert_eq!(read_set(bytes), None, "{bytes:?}");

            for index in [0, 1, 5000, REGISTERS - 1] {
                let mut sketch = header(SPARSE);
                sketch.extend_from_slice(bytes);
                // Told or not, as only part of it is read, but without a panic.
                raise_sparse(&mut sketch, index, 3);
            }
        }

        let mut value = header(SPARSE);
        value.push(0x00);
        assert_eq!(raise_sparse(&mut value, 9, 3), None);
        assert_eq!(
            raise_sparse(&mut value, 0, SPARSE_VALUE_MAX + 1),
            Some(Raised::TooMuch)
        );
    }
}
