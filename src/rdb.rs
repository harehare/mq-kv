//! Reads an RDB file, the dump of Redis and Valkey, to bring data over.
//!
//! The layouts are those of `rdb.c` of Valkey 9.2. Each value is rebuilt with
//! the commands that would make it, so it is checked and stored as any other.
//! What cannot be read stops the load: nothing is left out without a word.

use std::collections::BTreeSet;

use crate::command::{self, Context, Log, claim_command, entries_read, table};
use crate::db::{Bytes, Databases, Db, DbIndex};
use crate::resp::Reply;
use crate::stream::StreamId;

/// The newest version of Valkey known here, that of 9.2.
mod write;

pub use write::{Dumped, dump};

const VALKEY_VERSION: u32 = 81;
/// Elements per command.
const BATCH: usize = 64;
/// No string of a server is longer.
const LONGEST: u64 = 512 * 1024 * 1024;

// Types of values.
const STRING: u8 = 0;
const LIST: u8 = 1;
const SET: u8 = 2;
const ZSET: u8 = 3;
const HASH: u8 = 4;
const ZSET_2: u8 = 5;
const SET_INTSET: u8 = 11;
const HASH_LISTPACK: u8 = 16;
const ZSET_LISTPACK: u8 = 17;
const LIST_QUICKLIST_2: u8 = 18;
const STREAM_LISTPACKS: u8 = 15;
const STREAM_LISTPACKS_2: u8 = 19;
const SET_LISTPACK: u8 = 20;
const STREAM_LISTPACKS_3: u8 = 21;
/// A hash with expiring fields, of Valkey. Redis uses these numbers otherwise.
const HASH_2: u8 = 22;
const PATH_HASH: u8 = 23;

// What comes before or instead of a key.
const SLOT_INFO: u8 = 244;
const FUNCTION2: u8 = 245;
const MODULE_AUX: u8 = 247;
const IDLE: u8 = 248;
const FREQ: u8 = 249;
const AUX: u8 = 250;
const RESIZEDB: u8 = 251;
const EXPIRETIME_MS: u8 = 252;
const EXPIRETIME: u8 = 253;
const SELECTDB: u8 = 254;
const END: u8 = 255;

/// What came of a load.
#[derive(Debug, Default, PartialEq)]
pub struct Loaded {
    /// Keys made.
    pub keys: usize,
    /// Keys left out as their time had passed.
    pub expired: usize,
}

type Result<T> = std::result::Result<T, String>;

fn cut() -> String {
    "the file ends too soon".to_string()
}

fn damaged(what: &str) -> String {
    format!("damaged {what}")
}

/// The CRC of the dumps: Jones' polynomial, reflected.
fn crc64(data: &[u8]) -> u64 {
    let table: [u64; 256] = std::array::from_fn(|byte| {
        (0..8).fold(byte as u64, |crc, _| {
            (crc >> 1) ^ (0x95ac_9329_ac4b_c9b5 * (crc & 1))
        })
    });
    data.iter()
        .fold(0, |crc, &b| table[usize::from(crc as u8 ^ b)] ^ (crc >> 8))
}

/// A length, or how the string that follows is packed.
enum Length {
    Plain(u64),
    Encoded(u8),
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(n).ok_or_else(cut)?;
        self.0 = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (taken, rest) = self.0.split_first_chunk().ok_or_else(cut)?;
        self.0 = rest;
        Ok(*taken)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn length_or_encoding(&mut self) -> Result<Length> {
        let first = self.byte()?;
        let low = first & 0x3f;

        Ok(match first >> 6 {
            0 => Length::Plain(low.into()),
            1 => Length::Plain(u64::from(low) << 8 | u64::from(self.byte()?)),
            3 => Length::Encoded(low),
            _ if first == 0x80 => Length::Plain(u32::from_be_bytes(self.array()?).into()),
            _ if first == 0x81 => Length::Plain(u64::from_be_bytes(self.array()?)),
            _ => return Err(damaged("length")),
        })
    }

    fn length(&mut self) -> Result<u64> {
        match self.length_or_encoding()? {
            Length::Plain(n) => Ok(n),
            Length::Encoded(_) => Err(damaged("length")),
        }
    }

    fn string(&mut self) -> Result<Bytes> {
        let number = |n: i64| n.to_string().into_bytes();

        Ok(match self.length_or_encoding()? {
            Length::Plain(n) => self.take(usize::try_from(n).map_err(|_| cut())?)?.to_vec(),
            Length::Encoded(0) => number(i8::from_le_bytes(self.array()?).into()),
            Length::Encoded(1) => number(i16::from_le_bytes(self.array()?).into()),
            Length::Encoded(2) => number(i32::from_le_bytes(self.array()?).into()),
            Length::Encoded(3) => {
                let packed = self.length()?;
                let length = self.length()?;

                if length > LONGEST {
                    return Err(damaged("compressed string"));
                }

                let packed = self.take(usize::try_from(packed).map_err(|_| cut())?)?;
                unpack(packed, length as usize)?
            }
            Length::Encoded(_) => return Err(damaged("string")),
        })
    }

    fn millis(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    /// A score of the old sorted sets: its digits, or a length that means more.
    fn written_double(&mut self) -> Result<f64> {
        Ok(match self.byte()? {
            253 => return Err(damaged("score")),
            254 => f64::INFINITY,
            255 => f64::NEG_INFINITY,
            n => std::str::from_utf8(self.take(n.into())?)
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or_else(|| damaged("score"))?,
        })
    }

    fn stream_id(&mut self) -> Result<StreamId> {
        Ok(StreamId {
            ms: u64::from_be_bytes(self.array()?),
            seq: u64::from_be_bytes(self.array()?),
        })
    }

    /// An ID written as two lengths.
    fn counted_id(&mut self) -> Result<StreamId> {
        Ok(StreamId {
            ms: self.length()?,
            seq: self.length()?,
        })
    }
}

/// LZF, as `lzf_decompress` reads it.
fn unpack(packed: &[u8], length: usize) -> Result<Bytes> {
    let broken = || damaged("compressed string");
    let mut input = Reader(packed);
    // A file may claim more than it holds, so this is not all taken up front.
    let mut out = Vec::with_capacity(length.min(packed.len().saturating_mul(4)));

    while !input.0.is_empty() {
        let control = usize::from(input.byte()?);

        if control < 32 {
            out.extend_from_slice(input.take(control + 1)?);
        } else {
            let mut run = control >> 5;

            if run == 7 {
                run += usize::from(input.byte()?);
            }

            let back = (control & 0x1f) << 8 | usize::from(input.byte()?);
            let from = out.len().checked_sub(back + 1).ok_or_else(broken)?;

            // The run may reach into what it writes itself.
            for i in from..from + run + 2 {
                out.push(out[i]);
            }
        }

        if out.len() > length {
            return Err(broken());
        }
    }

    (out.len() == length).then_some(out).ok_or_else(broken)
}

/// The elements of a listpack, numbers as their text.
fn listpack(data: &[u8]) -> Result<Vec<Bytes>> {
    let mut input = Reader(data);
    let total = u32::from_le_bytes(input.array()?);

    if total as usize != data.len() {
        return Err(damaged("listpack"));
    }

    // The count, which is not kept for long ones.
    input.take(2)?;
    let mut out = Vec::new();

    loop {
        let before = input.0.len();
        let first = input.byte()?;
        let signed = |raw: u64, bits: u32| ((raw << (64 - bits)) as i64) >> (64 - bits);
        let mut little = |n: usize| -> Result<u64> {
            let mut all = [0; 8];
            all[..n].copy_from_slice(input.take(n)?);
            Ok(u64::from_le_bytes(all))
        };
        let number = |n: i64| n.to_string().into_bytes();
        let element = match first {
            0xff => break,
            0..=0x7f => number(first.into()),
            0x80..=0xbf => input.take(usize::from(first & 0x3f))?.to_vec(),
            0xc0..=0xdf => {
                let raw = u64::from(first & 0x1f) << 8 | little(1)?;
                number(signed(raw, 13))
            }
            0xe0..=0xef => {
                let length = u64::from(first & 0x0f) << 8 | little(1)?;
                input.take(length as usize)?.to_vec()
            }
            0xf0 => {
                let length = little(4)?;
                input.take(length as usize)?.to_vec()
            }
            0xf1 => number(signed(little(2)?, 16)),
            0xf2 => number(signed(little(3)?, 24)),
            0xf3 => number(signed(little(4)?, 32)),
            0xf4 => number(little(8)? as i64),
            _ => return Err(damaged("listpack")),
        };
        // The length again, to go backwards by, seven bits a byte.
        let used = before - input.0.len();
        let back = match used {
            0..128 => 1,
            128..16_384 => 2,
            16_384..2_097_152 => 3,
            2_097_152..268_435_456 => 4,
            _ => 5,
        };
        input.take(back)?;
        out.push(element);
    }

    if !input.0.is_empty() {
        return Err(damaged("listpack"));
    }

    Ok(out)
}

/// The members of an intset, as their text.
fn intset(data: &[u8]) -> Result<Vec<Bytes>> {
    let mut input = Reader(data);
    let width = u32::from_le_bytes(input.array()?) as usize;
    let count = u32::from_le_bytes(input.array()?) as usize;

    if !matches!(width, 2 | 4 | 8) || count.checked_mul(width) != Some(input.0.len()) {
        return Err(damaged("intset"));
    }

    Ok(input
        .0
        .chunks(width)
        .map(|chunk| {
            let negative = chunk[width - 1] & 0x80 != 0;
            let mut all = [if negative { 0xff } else { 0 }; 8];
            all[..width].copy_from_slice(chunk);
            i64::from_le_bytes(all).to_string().into_bytes()
        })
        .collect())
}

fn words(text: &str) -> Bytes {
    text.as_bytes().to_vec()
}

/// The keyspace being filled.
struct Builder<'a> {
    db: &'a mut Db,
    log: &'a mut Log,
}

impl Builder<'_> {
    fn run(&mut self, args: &[Bytes]) -> Result<()> {
        let command = table::lookup(&args[0]).ok_or_else(|| damaged("value"))?;
        let mut ctx = Context::replaying(self.db, self.log);

        match command::run(&mut ctx, command.command, args) {
            Reply::Error(e) => Err(format!("{}: {e}", command.name)),
            _ => Ok(()),
        }
    }

    /// Runs `name key part...`, with no more than `BATCH` items of `width`
    /// arguments at a time.
    fn batched(&mut self, name: &str, key: &[u8], items: Vec<Bytes>, width: usize) -> Result<()> {
        for part in items.chunks(BATCH * width) {
            let mut args = vec![words(name), key.to_vec()];
            args.extend_from_slice(part);
            self.run(&args)?;
        }

        Ok(())
    }

    /// Fields and values, and the time of each field that has one.
    fn hash(&mut self, key: &[u8], fields: Vec<(Bytes, Bytes, Option<u64>)>) -> Result<()> {
        let pairs = fields.iter().flat_map(|(f, v, _)| [f.clone(), v.clone()]);
        self.batched("HSET", key, pairs.collect(), 2)?;

        for (field, _, at) in fields {
            if let Some(at) = at {
                let at = words(&at.to_string());
                let args = [words("HPEXPIREAT"), key.to_vec(), at];
                self.run(&[&args[..], &[words("FIELDS"), words("1"), field]].concat())?;
            }
        }

        Ok(())
    }

    fn sorted_set(&mut self, key: &[u8], members: Vec<(Bytes, f64)>) -> Result<()> {
        let args = members
            .into_iter()
            .flat_map(|(member, score)| [words(&score.to_string()), member]);
        self.batched("ZADD", key, args.collect(), 2)
    }

    fn stream(&mut self, key: &[u8], kind: u8, input: &mut Reader, make: bool) -> Result<()> {
        let mut entries: Vec<(StreamId, Vec<Bytes>)> = Vec::new();

        for _ in 0..input.length()? {
            let node = input.string()?;
            let master = Reader(&node).stream_id()?;
            stream_node(master, &listpack(&input.string()?)?, &mut entries)?;
        }

        // The length, which the entries say.
        input.length()?;
        let last = input.counted_id()?;
        let (mut deleted, mut added) = (StreamId::MIN, entries.len() as u64);

        if kind != STREAM_LISTPACKS {
            // The first ID, which the entries say.
            input.counted_id()?;
            deleted = input.counted_id()?;
            added = input.length()?;
        }

        let mut groups = Vec::new();

        for _ in 0..input.length()? {
            let name = input.string()?;
            let delivered = input.counted_id()?;
            let read = match kind {
                STREAM_LISTPACKS => None,
                // All ones where it is not known.
                _ => Some(input.length()?).filter(|&n| n != u64::MAX),
            };
            let mut pending = std::collections::BTreeMap::new();

            for _ in 0..input.length()? {
                let id = input.stream_id()?;
                let at = input.millis()?;
                pending.insert(id, (at, input.length()?));
            }

            let mut consumers = Vec::new();

            for _ in 0..input.length()? {
                let consumer = input.string()?;
                // When it was last seen, and when it last did something.
                input.take(if kind == STREAM_LISTPACKS_3 { 16 } else { 8 })?;
                let mut owns = Vec::new();

                for _ in 0..input.length()? {
                    owns.push(input.stream_id()?);
                }

                consumers.push((consumer, owns));
            }

            groups.push((name, delivered, read, pending, consumers));
        }

        if !make {
            return Ok(());
        }

        let id_text = |id: StreamId| words(&id.to_string());
        // Deleted entries that are still pending: added to be claimed, and
        // deleted again.
        let there: BTreeSet<StreamId> = entries.iter().map(|(id, _)| *id).collect();
        let gone: BTreeSet<StreamId> = groups
            .iter()
            .flat_map(|group| group.3.keys().copied())
            .filter(|id| !there.contains(id))
            .collect();
        entries.extend(gone.iter().map(|&id| (id, vec![words("x"), words("y")])));
        entries.sort_by_key(|(id, _)| *id);
        let none = entries.is_empty();

        for (id, fields) in entries {
            let mut args = vec![words("XADD"), key.to_vec(), id_text(id)];
            args.extend(fields);
            self.run(&args)?;
        }

        // An empty one is made by adding an entry that is cut at once.
        if none {
            let cut = ["MAXLEN", "0", "0-1", "x", "y"].map(words);
            self.run(&[&[words("XADD"), key.to_vec()][..], &cut].concat())?;
        }

        for (name, delivered, read, pending, consumers) in groups {
            let group = |verb: &str, rest: &[Bytes]| {
                [&[words("XGROUP"), words(verb), key.to_vec()][..], rest].concat()
            };
            self.run(&group(
                "CREATE",
                &[
                    name.clone(),
                    id_text(delivered),
                    words("ENTRIESREAD"),
                    entries_read(read),
                ],
            ))?;

            for (consumer, owns) in consumers {
                self.run(&group("CREATECONSUMER", &[name.clone(), consumer.clone()]))?;

                for id in owns {
                    let &(at, times) = pending.get(&id).ok_or_else(|| damaged("stream"))?;
                    self.run(&claim_command(key, &name, &consumer, id, at, times))?;
                }
            }
        }

        let gone: Vec<Bytes> = gone.into_iter().map(id_text).collect();
        self.batched("XDEL", key, gone, 1)?;
        // Last, as the additions and deletions above move the counters.
        self.run(&[
            words("XSETID"),
            key.to_vec(),
            id_text(last),
            words("ENTRIESADDED"),
            words(&added.to_string()),
            words("MAXDELETEDID"),
            id_text(deleted),
        ])
    }

    /// Reads the value of `key`, and makes it unless its time has passed.
    fn value(
        &mut self,
        kind: u8,
        key: &[u8],
        input: &mut Reader,
        now: u64,
        make: bool,
    ) -> Result<()> {
        let strings = |input: &mut Reader, each: u64| -> Result<Vec<Bytes>> {
            let count = input.length()?.checked_mul(each).ok_or_else(cut)?;
            (0..count).map(|_| input.string()).collect()
        };

        match kind {
            STRING => {
                let value = input.string()?;

                if make {
                    self.run(&[words("SET"), key.to_vec(), value])?;
                }
            }
            LIST | SET | SET_LISTPACK | SET_INTSET => {
                let items = match kind {
                    SET_LISTPACK => listpack(&input.string()?)?,
                    SET_INTSET => intset(&input.string()?)?,
                    _ => strings(input, 1)?,
                };

                if make {
                    let name = if kind == LIST { "RPUSH" } else { "SADD" };
                    self.batched(name, key, items, 1)?;
                }
            }
            LIST_QUICKLIST_2 => {
                for _ in 0..input.length()? {
                    let container = input.length()?;
                    let node = input.string()?;
                    let items = match container {
                        1 => vec![node],
                        2 => listpack(&node)?,
                        _ => return Err(damaged("list")),
                    };

                    if make {
                        self.batched("RPUSH", key, items, 1)?;
                    }
                }
            }
            ZSET | ZSET_2 => {
                let mut members = Vec::new();

                for _ in 0..input.length()? {
                    let member = input.string()?;
                    let score = match kind {
                        ZSET => input.written_double()?,
                        _ => f64::from_le_bytes(input.array()?),
                    };
                    members.push((member, score));
                }

                if make {
                    self.sorted_set(key, members)?;
                }
            }
            ZSET_LISTPACK => {
                let mut items = listpack(&input.string()?)?.into_iter();
                let mut members = Vec::new();

                while let Some(member) = items.next() {
                    let score = items
                        .next()
                        .and_then(|s| String::from_utf8(s).ok()?.parse().ok())
                        .ok_or_else(|| damaged("sorted set"))?;
                    members.push((member, score));
                }

                if make {
                    self.sorted_set(key, members)?;
                }
            }
            HASH | HASH_LISTPACK => {
                let items = match kind {
                    HASH_LISTPACK => listpack(&input.string()?)?,
                    _ => strings(input, 2)?,
                };

                if items.len() % 2 != 0 {
                    return Err(damaged("hash"));
                }

                if make {
                    self.batched("HSET", key, items, 2)?;
                }
            }
            HASH_2 => {
                let mut fields = Vec::new();

                for _ in 0..input.length()? {
                    let (field, value) = (input.string()?, input.string()?);
                    // -1 for none.
                    let at = Some(input.millis()?).filter(|&at| at != u64::MAX);

                    if at.is_none_or(|at| at > now) {
                        fields.push((field, value, at));
                    }
                }

                if make {
                    self.hash(key, fields)?;
                }
            }
            PATH_HASH => {
                for _ in 0..input.length()? {
                    let path = input.string()?;

                    for pair in strings(input, 2)?.chunks(BATCH * 2) {
                        let count = words(&(pair.len() / 2).to_string());
                        let head = [words("PHSET"), key.to_vec(), path.clone()];
                        let args = [&head[..], &[words("FIELDS"), count], pair].concat();

                        if make {
                            self.run(&args)?;
                        }
                    }
                }
            }
            STREAM_LISTPACKS | STREAM_LISTPACKS_2 | STREAM_LISTPACKS_3 => {
                self.stream(key, kind, input, make)?;
            }
            _ => {
                return Err(format!(
                    "a value of type {kind}, which cannot be read; module data and the forms \
                     of old or other servers are not: load and save it with Valkey first"
                ));
            }
        }

        Ok(())
    }
}

/// The entries of one node of a stream. The first element says what the node
/// holds; each entry is told apart from that.
fn stream_node(
    master: StreamId,
    items: &[Bytes],
    out: &mut Vec<(StreamId, Vec<Bytes>)>,
) -> Result<()> {
    const DELETED: i64 = 1;
    const SAME_FIELDS: i64 = 2;
    let broken = || damaged("stream");
    let mut items = items.iter();
    let mut next = || items.next().cloned().ok_or_else(broken);
    let number = |item: Bytes| -> Result<i64> {
        let text = std::str::from_utf8(&item).map_err(|_| broken())?;
        text.parse().map_err(|_| broken())
    };

    let entries = number(next()?)?.saturating_add(number(next()?)?);
    let names: Vec<Bytes> = (0..number(next()?)?)
        .map(|_| next())
        .collect::<Result<_>>()?;
    // Ends the first element.
    next()?;

    for _ in 0..entries {
        let flags = number(next()?)?;
        let id = StreamId {
            ms: master.ms.wrapping_add(number(next()?)? as u64),
            seq: master.seq.wrapping_add(number(next()?)? as u64),
        };
        let mut fields = Vec::new();

        if flags & SAME_FIELDS != 0 {
            for name in &names {
                fields.extend([name.clone(), next()?]);
            }
        } else {
            for _ in 0..number(next()?)? {
                fields.extend([next()?, next()?]);
            }
        }

        // The size of the entry, to go backwards by.
        next()?;

        if flags & DELETED == 0 {
            out.push((id, fields));
        }
    }

    Ok(())
}

/// Checks the start and the end of a file, and returns what is between.
fn body(data: &[u8]) -> Result<&[u8]> {
    let (head, rest) = data.split_first_chunk::<9>().ok_or_else(cut)?;
    let version: u32 = std::str::from_utf8(&head[6..])
        .ok()
        .and_then(|v| v.parse().ok())
        .ok_or("not an RDB file")?;
    let known = match &head[..6] {
        // Later versions of Redis keep the common types as they were.
        b"REDIS0" => version < 80,
        b"VALKEY" => (80..=VALKEY_VERSION).contains(&version),
        _ => return Err("not an RDB file".to_string()),
    };

    if !known {
        return Err(format!("RDB version {version} is newer than what is known"));
    }

    // From version 5 on a checksum follows the end.
    if version < 5 {
        return Ok(rest);
    }

    let (covered, told) = data.split_last_chunk::<8>().ok_or_else(cut)?;
    let told = u64::from_le_bytes(*told);

    // None where checksums are turned off.
    if told != 0 && told != crc64(covered) {
        return Err("the checksum is wrong: the file is damaged".to_string());
    }

    rest.len()
        .checked_sub(8)
        .map(|length| &rest[..length])
        .ok_or_else(cut)
}

/// Why a `DUMP` payload of Valkey or Redis is refused.
pub(crate) enum Refused {
    /// Its version or checksum: it may not be such a payload at all.
    Payload,
    /// What it holds cannot be read.
    Data,
}

/// Makes `key` in `db` from a `DUMP` payload of Valkey or Redis: the type, the
/// value as a file has it, the version and the checksum.
pub(crate) fn restore(db: &mut Db, key: &[u8], payload: &[u8]) -> std::result::Result<(), Refused> {
    let (covered, sum) = payload.split_last_chunk::<8>().ok_or(Refused::Payload)?;
    let (body, version) = covered.split_last_chunk::<2>().ok_or(Refused::Payload)?;
    let version = u32::from(u16::from_le_bytes(*version));

    if !(1..=VALKEY_VERSION).contains(&version) || crc64(covered) != u64::from_le_bytes(*sum) {
        return Err(Refused::Payload);
    }

    let mut input = Reader(body);
    let kind = input.byte().map_err(|_| Refused::Data)?;

    // Only Valkey means a hash with expiring fields or a path hash by these.
    if kind >= HASH_2 && version < 80 {
        return Err(Refused::Data);
    }

    let mut log = Log::default();
    let mut builder = Builder { db, log: &mut log };
    // Expired fields are kept: they end as any others do.
    builder
        .value(kind, key, &mut input, 0, true)
        .map_err(|_| Refused::Data)?;

    if !input.0.is_empty() {
        return Err(Refused::Data);
    }

    Ok(())
}

/// Reads a whole file into a keyspace of its own, so that a file that cannot be
/// read changes nothing. Keys whose time has passed at `now` are left out.
pub fn load(data: &[u8], now: u64) -> Result<(Databases, Loaded)> {
    let redis = data.starts_with(b"REDIS");
    let mut input = Reader(body(data)?);
    let mut dbs = Databases::default();
    let mut at = DbIndex::FIRST;
    let mut log = Log::default();
    let mut loaded = Loaded::default();
    let mut expiry = None;

    loop {
        match input.byte()? {
            END => break,
            SELECTDB => {
                let number = input.length()?;
                at = i64::try_from(number)
                    .ok()
                    .and_then(DbIndex::new)
                    .ok_or_else(|| format!("database {number} is more than there are"))?;
            }
            EXPIRETIME => {
                expiry = Some(u64::from(u32::from_le_bytes(input.array()?)) * 1000);
            }
            EXPIRETIME_MS => expiry = Some(input.millis()?),
            // What is known of its use, which is not carried over.
            FREQ => {
                input.byte()?;
            }
            IDLE => {
                input.length()?;
            }
            AUX => {
                input.string()?;
                input.string()?;
            }
            RESIZEDB => {
                input.length()?;
                input.length()?;
            }
            SLOT_INFO => {
                for _ in 0..3 {
                    input.length()?;
                }
            }
            FUNCTION2 => return Err("it holds Lua functions, which are not supported".into()),
            MODULE_AUX => return Err("it holds module data, which is not supported".into()),
            kind if kind >= 240 => return Err(format!("opcode {kind}, which cannot be read")),
            kind => {
                let key = input.string()?;
                let make = expiry.is_none_or(|at| at > now);
                let named = |e: String| format!("key {:?}: {e}", String::from_utf8_lossy(&key));

                let mut builder = Builder {
                    db: &mut dbs[at],
                    log: &mut log,
                };

                if redis && kind >= HASH_2 {
                    return Err(named(format!("type {kind} is particular to Redis")));
                }

                builder
                    .value(kind, &key, &mut input, now, make)
                    .map_err(named)?;

                if make {
                    if let Some(at) = expiry {
                        let at = words(&at.to_string());
                        builder.run(&[words("PEXPIREAT"), key, at])?;
                    }
                } else {
                    loaded.expired += 1;
                }

                expiry = None;
            }
        }
    }

    // Counted at the end: a hash whose fields had all expired is not there.
    loaded.keys = dbs.iter().map(|(_, db)| db.dict.len()).sum();

    Ok((dbs, loaded))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_checksum_is_that_of_the_dumps() {
        assert_eq!(crc64(b"123456789"), 0xe9c6_d914_c4b8_d9ca);
    }

    #[test]
    fn runs_of_lzf_may_overlap() {
        // "ab", then 6 bytes from 2 back.
        assert_eq!(unpack(&[1, b'a', b'b', 0x80, 1], 8).unwrap(), b"abababab");
        assert!(unpack(&[0x80, 1], 8).is_err(), "nothing to copy yet");
        assert!(unpack(&[1, b'a', b'b'], 3).is_err(), "too short");
    }

    #[test]
    fn a_file_cut_anywhere_is_refused_and_does_not_panic() {
        // An empty database with no checksum, and a list of a listpack.
        let mut file = b"VALKEY081\xfe\x00\x12\x01l\x01\x02".to_vec();
        let pack = [10, 0, 0, 0, 1, 0, 0x81, b'a', 2, 0xff];
        file.push(pack.len() as u8);
        file.extend(pack);
        file.push(END);
        file.extend([0; 8]);
        assert_eq!(load(&file, 0).unwrap().1.keys, 1);

        for length in 0..file.len() {
            assert!(load(&file[..length], 0).is_err(), "{length}");
        }
    }
}
