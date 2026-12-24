//! `SLOWLOG`.

use super::{Store, bulk, error, subcommand, text};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stats::Slow;

fn entry(e: &Slow) -> Reply {
    Reply::Array(vec![
        Reply::Int(e.id as i64),
        Reply::Int((e.at / 1000) as i64),
        Reply::Int(e.micros as i64),
        Reply::Array(e.args.iter().map(|a| Reply::Bulk(a.clone())).collect()),
        bulk(&e.addr),
        bulk(&e.name),
    ])
}

impl Store {
    /// `SLOWLOG`
    pub(super) fn slowlog(&mut self, args: &[Bytes]) -> Reply {
        let (sub, rest) = subcommand(args);

        match (sub.as_slice(), rest) {
            (b"LEN", []) => Reply::Int(self.stats.slow.len() as i64),
            (b"RESET", []) => {
                self.stats.slow.clear();
                Reply::ok()
            }
            (b"GET", count) if count.len() <= 1 => {
                let count = match count.first() {
                    None => 10,
                    Some(n) => match text(n).parse::<i64>() {
                        Ok(-1) => usize::MAX,
                        Ok(n) if n >= 0 => n as usize,
                        _ => return error("ERR count should be -1 or greater"),
                    },
                };

                Reply::Array(self.stats.slow.iter().take(count).map(entry).collect())
            }
            _ => error("ERR SLOWLOG takes GET, LEN or RESET"),
        }
    }
}
