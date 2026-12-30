//! `LCS`: the longest subsequence two strings share, by the usual table of the
//! lengths shared by each pair of their beginnings.

use super::{Error, Result, parse_int, typed};
use crate::command::Context;
use crate::db::Bytes;
use crate::resp::{BulkLimit, Reply};

/// What is asked for.
#[derive(PartialEq)]
enum Wanted {
    Text,
    Length,
    /// Where the shared runs are, in each string.
    Ranges {
        with_length: bool,
        min_length: u64,
    },
}

fn parse(options: &[Bytes]) -> std::result::Result<Wanted, Error> {
    let (mut length, mut ranges, mut with_length, mut min_length) = (false, false, false, 0);
    let mut options = options.iter();

    while let Some(word) = options.next() {
        match word.to_ascii_uppercase().as_slice() {
            b"IDX" => ranges = true,
            b"LEN" => length = true,
            b"WITHMATCHLEN" => with_length = true,
            b"MINMATCHLEN" => {
                let n = parse_int(options.next().ok_or(Error::Syntax)?)?;
                min_length = n.max(0).unsigned_abs();
            }
            _ => return Err(Error::Syntax),
        }
    }

    match (length, ranges) {
        (true, true) => Err(Error::Other(
            "ERR If you want both the length and indexes, please just use IDX.",
        )),
        (true, false) => Ok(Wanted::Length),
        (false, true) => Ok(Wanted::Ranges {
            with_length,
            min_length,
        }),
        (false, false) => Ok(Wanted::Text),
    }
}

/// The length shared by the first `i` bytes of `a` and the first `j` of `b`.
struct Table {
    lengths: Vec<u32>,
    width: usize,
}

impl Table {
    fn of(a: &[u8], b: &[u8], longest: BulkLimit) -> std::result::Result<Self, Error> {
        let width = b.len() + 1;
        let size = (a.len() + 1)
            .checked_mul(width)
            .filter(|&n| n <= longest.get() / size_of::<u32>())
            .ok_or(Error::Other(
                "ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len",
            ))?;
        let mut table = Self {
            lengths: vec![0; size],
            width,
        };

        for i in 1..=a.len() {
            for j in 1..=b.len() {
                table.lengths[i * width + j] = if a[i - 1] == b[j - 1] {
                    table.at(i - 1, j - 1) + 1
                } else {
                    table.at(i - 1, j).max(table.at(i, j - 1))
                };
            }
        }

        Ok(table)
    }

    fn at(&self, i: usize, j: usize) -> u32 {
        self.lengths[i * self.width + j]
    }
}

/// A run shared by both, as the first and last position in each.
struct Run {
    a: (usize, usize),
    b: (usize, usize),
}

impl Run {
    fn len(&self) -> usize {
        self.a.1 - self.a.0 + 1
    }
}

/// Walks the table back from the end, giving the shared text and its runs,
/// last first.
fn trace(a: &[u8], b: &[u8], table: &Table) -> (Vec<u8>, Vec<Run>) {
    let (mut i, mut j) = (a.len(), b.len());
    let (mut text, mut runs) = (Vec::new(), Vec::new());
    let mut run: Option<Run> = None;

    while i > 0 && j > 0 {
        if a[i - 1] == b[j - 1] {
            text.push(a[i - 1]);
            i -= 1;
            j -= 1;

            match &mut run {
                Some(run) if run.a.0 == i + 1 && run.b.0 == j + 1 => {
                    run.a.0 = i;
                    run.b.0 = j;
                }
                _ => runs.extend(run.replace(Run {
                    a: (i, i),
                    b: (j, j),
                })),
            }
        } else {
            if table.at(i - 1, j) > table.at(i, j - 1) {
                i -= 1;
            } else {
                j -= 1;
            }

            runs.extend(run.take());
        }
    }

    runs.extend(run);
    text.reverse();
    (text, runs)
}

/// `LCS key1 key2 [LEN] [IDX] [MINMATCHLEN n] [WITHMATCHLEN]`
pub(super) fn execute(ctx: &mut Context, first: &[u8], second: &[u8], rest: &[Bytes]) -> Result {
    let mut read = |key| {
        const NOT_STRINGS: Error =
            Error::Other("ERR The specified keys must contain string values");
        let value: std::result::Result<_, Error> =
            (|| Ok(typed!(ctx, key, Str).map_or_else(Vec::new, |v| v.to_vec())))();
        value.map_err(|_| NOT_STRINGS)
    };
    let (a, b) = (read(first)?, read(second)?);
    let wanted = parse(rest)?;
    let table = Table::of(&a, &b, ctx.db.max_bulk)?;
    let length = table.at(a.len(), b.len());

    Ok(match wanted {
        Wanted::Length => Reply::count(length),
        Wanted::Text => Reply::Bulk(trace(&a, &b, &table).0),
        Wanted::Ranges {
            with_length,
            min_length,
        } => {
            let pair = |(from, to)| Reply::Array(vec![Reply::count(from), Reply::count(to)]);
            let matches = trace(&a, &b, &table)
                .1
                .into_iter()
                .filter(|run| run.len() as u64 >= min_length)
                .map(|run| {
                    let mut item = vec![pair(run.a), pair(run.b)];

                    if with_length {
                        item.push(Reply::count(run.len()));
                    }

                    Reply::Array(item)
                });
            Reply::Map(vec![
                Reply::Bulk(b"matches".to_vec()),
                Reply::Array(matches.collect()),
                Reply::Bulk(b"len".to_vec()),
                Reply::count(length),
            ])
        }
    })
}
