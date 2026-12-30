//! Strings used as arrays of bits: single bits, counts of them, operations
//! between strings, and integers of any width at any offset. Bit 0 is the
//! highest of the first byte.

use super::table::BitCmd;
use super::{Context, Error, Result, parse_int, range, typed, typed_or_insert};
use crate::db::{Bytes, Value};
use crate::resp::{BulkLimit, Reply};

const BAD_OFFSET: Error = Error::Other("ERR bit offset is not an integer or out of range");

/// Where a bit is, within the longest string there may be.
#[derive(Clone, Copy)]
struct Offset(u64);

impl Offset {
    fn new(bit: u64, longest: BulkLimit) -> std::result::Result<Self, Error> {
        let bits = longest.get() as u64 * 8;
        (bit < bits).then_some(Self(bit)).ok_or(BAD_OFFSET)
    }

    fn parse(text: &[u8], longest: BulkLimit) -> std::result::Result<Self, Error> {
        let bit = parse_int(text).map_err(|_| BAD_OFFSET)?;
        Self::new(u64::try_from(bit).map_err(|_| BAD_OFFSET)?, longest)
    }

    fn byte(self) -> usize {
        // Below the limit of a string, so it fits.
        (self.0 / 8) as usize
    }

    fn mask(self) -> u8 {
        0x80 >> (self.0 % 8)
    }

    /// The bit there, which is 0 past the end.
    fn read(self, bytes: &[u8]) -> bool {
        bytes.get(self.byte()).is_some_and(|b| b & self.mask() != 0)
    }

    /// Changes the bit there, which must be within `bytes`.
    fn write(self, bytes: &mut [u8], bit: bool) {
        if bit {
            bytes[self.byte()] |= self.mask();
        } else {
            bytes[self.byte()] &= !self.mask();
        }
    }
}

fn parse_bit(text: &[u8], error: &'static str) -> std::result::Result<bool, Error> {
    match text {
        b"0" => Ok(false),
        b"1" => Ok(true),
        _ => Err(Error::Other(error)),
    }
}

fn grow(bytes: &mut Vec<u8>, len: usize) {
    if bytes.len() < len {
        bytes.resize(len, 0);
    }
}

fn set_bit(ctx: &mut Context, args: &[Bytes], key: &[u8], at: &[u8], bit: &[u8]) -> Result {
    let at = Offset::parse(at, ctx.db.max_bulk)?;
    let bit = parse_bit(bit, "ERR bit is not an integer or out of range")?;
    let value = typed_or_insert!(ctx, key, Str);
    let old = at.read(value);
    let changed = old != bit || value.len() <= at.byte();

    if changed {
        value.edit(|bytes| {
            grow(bytes, at.byte() + 1);
            at.write(bytes, bit);
        });
        ctx.record(args);
    }

    Ok(Reply::Int(old.into()))
}

/// Which bits `BITCOUNT` and `BITPOS` look at, as given: in bytes or bits,
/// negative ones counting from the end.
struct Span {
    start: i64,
    end: i64,
    in_bits: bool,
}

impl Span {
    fn parse(start: &[u8], end: &[u8], unit: &[Bytes]) -> std::result::Result<Self, Error> {
        let in_bits = match unit {
            [] => false,
            [unit] if unit.eq_ignore_ascii_case(b"BYTE") => false,
            [unit] if unit.eq_ignore_ascii_case(b"BIT") => true,
            _ => return Err(Error::Syntax),
        };
        Ok(Self {
            start: parse_int(start)?,
            end: parse_int(end)?,
            in_bits,
        })
    }

    /// Whether both ends count from the back, and the wrong way round. Only
    /// `BITCOUNT` takes that to mean nothing: `BITPOS` moves them to the start.
    fn is_reversed(&self) -> bool {
        self.start < 0 && self.end < 0 && self.start > self.end
    }

    /// The first bit and the one after the last, of a string of `len` bytes.
    fn bits(&self, len: usize) -> (u64, u64) {
        let units = if self.in_bits { len * 8 } else { len };
        let width = if self.in_bits { 1 } else { 8 };
        // Valkey takes an end before the start of the string as its first unit.
        let end = self.end.max(-(units as i64));
        let (first, count) = range(self.start, end, units);
        (first as u64 * width, (first + count) as u64 * width)
    }
}

/// How many bytes `find` passes over at once.
const SKIP: usize = 64;

/// How many bits of `bytes` are 1. Counted a word at a time, which the compiler
/// turns into vector instructions.
fn all_ones(bytes: &[u8]) -> u64 {
    // Blocks of a fixed size, counted byte by byte, are what the compiler makes
    // vector instructions of.
    let (blocks, rest) = bytes.as_chunks::<64>();
    let in_block = |block: &[u8; 64]| block.iter().map(|b| b.count_ones()).sum::<u32>();
    let whole: u64 = blocks.iter().map(|b| u64::from(in_block(b))).sum();
    whole + rest.iter().map(|b| u64::from(b.count_ones())).sum::<u64>()
}

/// How many bits from `from` up to `to` are 1.
fn ones(bytes: &[u8], from: u64, to: u64) -> u64 {
    if from >= to {
        return 0;
    }

    let (first, last) = ((from / 8) as usize, ((to - 1) / 8) as usize);
    let whole = all_ones(&bytes[first..=last]);
    // Without those of the end bytes that are outside.
    let before = bytes[first] & !(0xff >> (from % 8));
    let after = bytes[last] & (0x7f >> ((to - 1) % 8));
    whole - u64::from(before.count_ones() + after.count_ones())
}

/// The first bit from `from` up to `to` that is `bit`.
fn find(bytes: &[u8], bit: bool, from: u64, to: u64) -> Option<u64> {
    let none_here = if bit { 0x00 } else { 0xff };
    let mut at = from;

    while at < to {
        if at.is_multiple_of(8) && at + 8 <= to && bytes[(at / 8) as usize] == none_here {
            let whole = &bytes[(at / 8) as usize..(to / 8) as usize];
            let (chunks, _) = whole.as_chunks::<SKIP>();
            let none = chunks.iter().take_while(|c| **c == [none_here; SKIP]);
            // At least the byte just looked at.
            at += (none.count() * SKIP).max(1) as u64 * 8;
        } else if Offset(at).read(bytes) == bit {
            return Some(at);
        } else {
            at += 1;
        }
    }

    None
}

/// `BITCOUNT key [start [end [BYTE|BIT]]]`
fn count(ctx: &mut Context, key: &[u8], options: &[Bytes]) -> Result {
    let span = match options {
        [] => None,
        [start] => Some(Span::parse(start, b"-1", &[])?),
        [start, end, unit @ ..] => Some(Span::parse(start, end, unit)?),
    };
    let Some(value) = typed!(ctx, key, Str) else {
        return Ok(Reply::Int(0));
    };
    let (from, to) = match span {
        None => (0, value.len() as u64 * 8),
        Some(span) if span.is_reversed() => (0, 0),
        Some(span) => span.bits(value.len()),
    };
    Ok(Reply::count(ones(value, from, to)))
}

/// `BITPOS key bit [start [end [BYTE|BIT]]]`
fn position(ctx: &mut Context, key: &[u8], bit: &[u8], options: &[Bytes]) -> Result {
    let bit = parse_bit(bit, "ERR The bit argument must be 1 or 0.")?;
    let (span, has_end) = match options {
        [] => (None, false),
        [start] => (Some(Span::parse(start, b"-1", &[])?), false),
        [start, end, unit @ ..] => (Some(Span::parse(start, end, unit)?), true),
    };
    let Some(value) = typed!(ctx, key, Str) else {
        // All zeros, without end.
        return Ok(Reply::Int(if bit { -1 } else { 0 }));
    };
    let len = value.len() as u64 * 8;
    let (from, to) = span.map_or((0, len), |s| s.bits(value.len()));

    Ok(match find(value, bit, from, to) {
        Some(at) => Reply::count(at),
        // Without an end, the string is taken to go on in zeros.
        None if !bit && !has_end && from < to => Reply::count(len),
        None => Reply::Int(-1),
    })
}

/// What `BITOP` does with the bytes of its sources.
#[derive(Clone, Copy)]
enum Operation {
    And,
    Or,
    Xor,
    Not,
}

impl Operation {
    fn parse(name: &[u8]) -> std::result::Result<Self, Error> {
        match name.to_ascii_uppercase().as_slice() {
            b"AND" => Ok(Self::And),
            b"OR" => Ok(Self::Or),
            b"XOR" => Ok(Self::Xor),
            b"NOT" => Ok(Self::Not),
            _ => Err(Error::Syntax),
        }
    }

    /// Makes `into` what comes of it and `with`, which goes on in zeros. `Not`
    /// has no use for `with`.
    fn apply(self, into: &mut [u8], with: &[u8]) {
        // Chosen once for all the bytes, which leaves a loop that vectorizes.
        match self {
            Self::And => zip_with(into, with, |a, b| a & b),
            Self::Or => zip_with(into, with, |a, b| a | b),
            Self::Xor => zip_with(into, with, |a, b| a ^ b),
            Self::Not => into.iter_mut().for_each(|a| *a = !*a),
        }
    }
}

fn zip_with(into: &mut [u8], with: &[u8], join: impl Fn(u8, u8) -> u8) {
    let (both, past) = into.split_at_mut(with.len().min(into.len()));
    both.iter_mut()
        .zip(with)
        .for_each(|(a, &b)| *a = join(*a, b));
    past.iter_mut().for_each(|a| *a = join(*a, 0));
}

/// `BITOP operation destination source...`, where shorter strings go on in
/// zeros.
fn operate(
    ctx: &mut Context,
    args: &[Bytes],
    operation: &[u8],
    to: &[u8],
    from: &[Bytes],
) -> Result {
    let operation = Operation::parse(operation)?;

    if matches!(operation, Operation::Not) && from.len() != 1 {
        return Err(Error::Other(
            "ERR BITOP NOT must be called with a single source key.",
        ));
    }

    let mut result: Vec<u8> = Vec::new();

    for (i, key) in from.iter().enumerate() {
        let source = typed!(ctx, key, Str).map_or(&[][..], |v| v);

        if i == 0 {
            result = source.to_vec();
            continue;
        }

        grow(&mut result, source.len());
        operation.apply(&mut result, source);
    }

    if matches!(operation, Operation::Not) {
        operation.apply(&mut result, &[]);
    }

    let len = result.len();
    let stored = (len > 0).then(|| Value::Str(result.as_slice().into()));
    let existed = ctx.db.store(to, stored, ctx.now);

    if existed || len > 0 {
        ctx.record(args);
    }

    Ok(Reply::count(len))
}

/// An integer of a `BITFIELD`: `i1` to `i64`, or `u1` to `u63`.
#[derive(Clone, Copy)]
struct IntType {
    signed: bool,
    width: u32,
}

impl IntType {
    fn parse(text: &[u8]) -> std::result::Result<Self, Error> {
        const BAD: Error = Error::Other(
            "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not \
             supported but i64 is.",
        );
        let (sign, width) = text.split_first().ok_or(BAD)?;
        let signed = match sign {
            b'i' => true,
            b'u' => false,
            _ => return Err(BAD),
        };
        let width = parse_int(width)
            .ok()
            .and_then(|w| u32::try_from(w).ok())
            .filter(|&w| w >= 1 && w <= if signed { 64 } else { 63 })
            .ok_or(BAD)?;
        Ok(Self { signed, width })
    }

    /// The least and the greatest it can hold.
    fn limits(self) -> (i128, i128) {
        if self.signed {
            let half = 1_i128 << (self.width - 1);
            (-half, half - 1)
        } else {
            (0, (1_i128 << self.width) - 1)
        }
    }

    fn read(self, bytes: &[u8], at: Offset) -> i128 {
        let raw = (0..u64::from(self.width)).fold(0_i128, |n, i| {
            n << 1 | i128::from(Offset(at.0 + i).read(bytes))
        });

        if raw > self.limits().1 {
            raw - (1_i128 << self.width)
        } else {
            raw
        }
    }

    /// Writes the low bits of `value`, which `bytes` must have room for.
    fn write(self, bytes: &mut [u8], at: Offset, value: i128) {
        for i in 0..self.width {
            let bit = value >> (self.width - 1 - i) & 1 != 0;
            Offset(at.0 + u64::from(i)).write(bytes, bit);
        }
    }

    /// `value` brought within the limits as `overflow` says.
    fn fit(self, value: i128, overflow: Overflow) -> Option<i128> {
        let (min, max) = self.limits();

        if (min..=max).contains(&value) {
            return Some(value);
        }

        match overflow {
            Overflow::Wrap => Some((value - min).rem_euclid(1_i128 << self.width) + min),
            Overflow::Saturate => Some(value.clamp(min, max)),
            Overflow::Fail => None,
        }
    }
}

#[derive(Clone, Copy)]
enum Overflow {
    Wrap,
    Saturate,
    Fail,
}

/// One thing a `BITFIELD` does.
#[derive(Clone, Copy)]
enum Field {
    Get,
    Set(i64, Overflow),
    Increment(i64, Overflow),
}

struct Operand {
    kind: IntType,
    at: Offset,
    field: Field,
}

impl Operand {
    /// The bytes a string needs for this to write into it.
    fn needed(&self) -> usize {
        match self.field {
            Field::Get => 0,
            _ => (self.at.0 + u64::from(self.kind.width)).div_ceil(8) as usize,
        }
    }
}

/// The offset of a field: a bit, or `#n` for the n-th of its width.
fn field_offset(
    text: &[u8],
    kind: IntType,
    longest: BulkLimit,
) -> std::result::Result<Offset, Error> {
    let (text, scale) = match text.strip_prefix(b"#") {
        Some(rest) => (rest, u64::from(kind.width)),
        None => (text, 1),
    };
    let bit = Offset::parse(text, longest)?
        .0
        .checked_mul(scale)
        .ok_or(BAD_OFFSET)?;
    // All of it must be within a string.
    Offset::new(bit + u64::from(kind.width) - 1, longest)?;
    Offset::new(bit, longest)
}

fn parse_fields(
    mut args: &[Bytes],
    longest: BulkLimit,
) -> std::result::Result<Vec<Operand>, Error> {
    let mut operands = Vec::new();
    let mut overflow = Overflow::Wrap;

    while let Some((word, rest)) = args.split_first() {
        let word = word.to_ascii_uppercase();

        if word == b"OVERFLOW" {
            let (mode, rest) = rest.split_first().ok_or(Error::Syntax)?;
            overflow = match mode.to_ascii_uppercase().as_slice() {
                b"WRAP" => Overflow::Wrap,
                b"SAT" => Overflow::Saturate,
                b"FAIL" => Overflow::Fail,
                _ => return Err(Error::Other("ERR Invalid OVERFLOW type specified")),
            };
            args = rest;
            continue;
        }

        let [kind, at, rest @ ..] = rest else {
            return Err(Error::Syntax);
        };
        let kind = IntType::parse(kind)?;
        let at = field_offset(at, kind, longest)?;
        let (field, rest) = match (word.as_slice(), rest) {
            (b"GET", rest) => (Field::Get, rest),
            (b"SET", [value, rest @ ..]) => (Field::Set(parse_int(value)?, overflow), rest),
            (b"INCRBY", [by, rest @ ..]) => (Field::Increment(parse_int(by)?, overflow), rest),
            _ => return Err(Error::Syntax),
        };
        operands.push(Operand { kind, at, field });
        args = rest;
    }

    Ok(operands)
}

/// Does one operation on `bytes`, which have room for what it writes.
fn apply_field(bytes: &mut [u8], operand: &Operand) -> Reply {
    let Operand { kind, at, field } = *operand;
    let old = kind.read(bytes, at);
    let (value, overflow, returns_new) = match field {
        Field::Get => return reply_int(old),
        Field::Set(value, overflow) => {
            // A negative number for an unsigned field is read as Valkey does:
            // as the large number with the same bits.
            let value = if kind.signed {
                i128::from(value)
            } else {
                i128::from(value as u64)
            };
            (value, overflow, false)
        }
        Field::Increment(by, overflow) => (old + i128::from(by), overflow, true),
    };

    match kind.fit(value, overflow) {
        Some(new) => {
            kind.write(bytes, at, new);
            reply_int(if returns_new { new } else { old })
        }
        None => Reply::Null,
    }
}

/// A value of at most 64 bits, signed or one short of unsigned.
fn reply_int(value: i128) -> Reply {
    Reply::Int(value as i64)
}

/// `BITFIELD key [GET type offset] [SET type offset value] [INCRBY type offset
/// increment] [OVERFLOW WRAP|SAT|FAIL] ...`, and `BITFIELD_RO` with only `GET`.
fn fields(
    ctx: &mut Context,
    args: &[Bytes],
    key: &[u8],
    rest: &[Bytes],
    read_only: bool,
) -> Result {
    let operands = parse_fields(rest, ctx.db.max_bulk)?;
    let needed = operands.iter().map(Operand::needed).max().unwrap_or(0);

    if read_only && needed > 0 {
        return Err(Error::Other(
            "ERR BITFIELD_RO only supports the GET subcommand",
        ));
    }

    if needed == 0 {
        let value = typed!(ctx, key, Str);
        let bytes: &[u8] = value.map_or(&[], |v| v);
        let replies = operands.iter().map(|o| reply_int(o.kind.read(bytes, o.at)));
        return Ok(Reply::Array(replies.collect()));
    }

    let mut replies = Vec::with_capacity(operands.len());
    typed_or_insert!(ctx, key, Str).edit(|bytes| {
        grow(bytes, needed);
        replies.extend(operands.iter().map(|o| apply_field(bytes, o)));
    });
    ctx.record(args);
    Ok(Reply::Array(replies))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: BitCmd, args: &[Bytes]) -> Result {
    use BitCmd as C;

    match (command, args) {
        (C::Setbit, [_, key, at, bit]) => set_bit(ctx, args, key, at, bit),
        (C::Getbit, [_, key, at]) => {
            let at = Offset::parse(at, ctx.db.max_bulk)?;
            let bit = typed!(ctx, key, Str).is_some_and(|v| at.read(v));
            Ok(Reply::Int(bit.into()))
        }
        (C::Bitcount, [_, key, options @ ..]) => count(ctx, key, options),
        (C::Bitpos, [_, key, bit, options @ ..]) => position(ctx, key, bit, options),
        (C::Bitop, [_, operation, to, from @ ..]) => operate(ctx, args, operation, to, from),
        (C::Bitfield, [_, key, rest @ ..]) => fields(ctx, args, key, rest, false),
        (C::BitfieldRo, [_, key, rest @ ..]) => fields(ctx, args, key, rest, true),
        _ => Err(Error::Arity),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shorter_source_goes_on_in_zeros() {
        for (operation, expected) in [
            (Operation::And, [0b1000, 0, 0]),
            (Operation::Or, [0b1110, 0b0101, 0b0011]),
            (Operation::Xor, [0b0110, 0b0101, 0b0011]),
        ] {
            let mut into = [0b1100, 0b0101, 0b0011];
            operation.apply(&mut into, &[0b1010]);
            assert_eq!(into, expected);
        }

        let mut into = [0x0f, 0];
        Operation::Not.apply(&mut into, &[]);
        assert_eq!(into, [0xf0, 0xff]);
    }

    /// The quick ways against one bit at a time.
    #[test]
    fn counting_and_finding_agree_with_one_bit_at_a_time() {
        let mut long = vec![0_u8; 300];
        long[0] = 0b0100_0000;
        long[130] = 1;
        long[299] = 0x80;
        let inverted: Vec<u8> = long.iter().map(|b| !b).collect();
        let ends = [0, 1, 7, 8, 9, 63, 64, 511, 512, 513, 1047, 1048, 2399, 2400];

        for bytes in [&long, &inverted] {
            for (from, to) in ends.iter().flat_map(|&f| ends.map(|t| (f, t))) {
                let set = |at: &u64| Offset(*at).read(bytes);
                let counted = (from..to).filter(set).count() as u64;
                assert_eq!(ones(bytes, from, to), counted, "{from} {to}");

                for bit in [false, true] {
                    let first = (from..to).find(|at| set(at) == bit);
                    assert_eq!(find(bytes, bit, from, to), first, "{bit} {from} {to}");
                }
            }
        }
    }
}
