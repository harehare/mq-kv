//! `SLOWLOG`, `COMMANDLOG` and `LATENCY`.

use super::{Store, bulk, error, subcommand, text};
use crate::db::{Bytes, now_ms};
use crate::resp::Reply;
use crate::stats::{Entry, LogKind};

fn entry(e: &Entry) -> Reply {
    Reply::Array(vec![
        Reply::count(e.id),
        Reply::count(e.at / 1000),
        Reply::count(e.value),
        Reply::Array(e.args.iter().map(|a| Reply::Bulk(a.clone())).collect()),
        bulk(&e.addr),
        bulk(&e.name),
    ])
}

/// How many entries are asked for, where -1 is all of them.
fn count(text_of: &[u8]) -> Option<usize> {
    match text(text_of).parse::<i64>() {
        Ok(-1) => Some(usize::MAX),
        Ok(n) if n >= 0 => Some(n as usize),
        _ => None,
    }
}

impl Store {
    fn entries(&mut self, kind: LogKind, count: usize) -> Reply {
        let entries = self.stats.log(kind).entries.iter().take(count);
        Reply::Array(entries.map(entry).collect())
    }

    fn reset_log(&mut self, kind: LogKind) -> Reply {
        self.stats.log(kind).entries.clear();
        Reply::ok()
    }

    /// `SLOWLOG`
    pub(super) fn slowlog(&mut self, args: &[Bytes]) -> Reply {
        let (sub, rest) = subcommand(args);

        match (sub.as_slice(), rest) {
            (b"LEN", []) => Reply::count(self.stats.log(LogKind::Slow).entries.len()),
            (b"RESET", []) => self.reset_log(LogKind::Slow),
            (b"GET", wanted) if wanted.len() <= 1 => {
                match wanted.first().map_or(Some(10), |n| count(n)) {
                    Some(n) => self.entries(LogKind::Slow, n),
                    None => error("ERR count should be -1 or greater"),
                }
            }
            _ => error("ERR SLOWLOG takes GET, LEN or RESET"),
        }
    }

    /// `COMMANDLOG GET count type | LEN type | RESET type`
    pub(super) fn commandlog(&mut self, args: &[Bytes]) -> Reply {
        const TYPE: &str =
            "ERR type should be one of the following: slow, large-request, large-reply";
        let (sub, rest) = subcommand(args);

        match (sub.as_slice(), rest) {
            (b"LEN", [kind]) => match LogKind::parse(kind) {
                Some(kind) => Reply::count(self.stats.log(kind).entries.len()),
                None => error(TYPE),
            },
            (b"RESET", [kind]) => match LogKind::parse(kind) {
                Some(kind) => self.reset_log(kind),
                None => error(TYPE),
            },
            (b"GET", [wanted, kind]) => match (count(wanted), LogKind::parse(kind)) {
                (None, _) => error("ERR count should be greater than or equal to -1"),
                (_, None) => error(TYPE),
                (Some(n), Some(kind)) => self.entries(kind, n),
            },
            _ => error("ERR COMMANDLOG takes GET, LEN or RESET"),
        }
    }

    /// What `LATENCY DOCTOR` says.
    fn latency_report(&self) -> String {
        let Some(threshold) = self.config.latency_threshold else {
            return "The latency monitor is off. CONFIG SET latency-monitor-threshold <ms> has it \
                    note what takes that long."
                .into();
        };
        let mut found: Vec<String> = Vec::new();

        for (event, series) in &self.stats.latency {
            found.push(format!(
                "{event}: {} seen, {} ms on average and {} ms at most.",
                series.count,
                series.sum / series.count.max(1),
                series.max
            ));
        }

        if found.is_empty() {
            return format!("Nothing took {} ms or more.", threshold.as_millis());
        }

        found.push(
            "SLOWLOG GET tells which commands were slow. One that goes through much data at once, \
             such as KEYS or SMEMBERS of a large set, holds up all others: SCAN and SSCAN do it in \
             steps, and UNLINK deletes without waiting."
                .into(),
        );
        found.join(" ")
    }

    /// How long calls of the commands `names` took, or of all.
    fn times(&self, names: &[Bytes]) -> Reply {
        let wanted = |name: &str| {
            let is = |n: &Bytes| n.eq_ignore_ascii_case(name.as_bytes());
            names.is_empty() || names.iter().any(is)
        };
        let mut out = Vec::new();

        for (name, calls) in self.stats.commands_called() {
            let Some(times) = calls.times.as_ref().filter(|_| wanted(&name)) else {
                continue;
            };
            let powers = times.up_to_powers().into_iter();
            let powers = powers.flat_map(|(micros, n)| [Reply::count(micros), Reply::count(n)]);
            out.push(bulk(name));
            out.push(Reply::Map(vec![
                bulk("calls"),
                Reply::count(times.total()),
                bulk("histogram_usec"),
                Reply::Map(powers.collect()),
            ]));
        }

        Reply::Map(out)
    }

    /// `LATENCY LATEST | HISTORY event | GRAPH event | HISTOGRAM [command...] | DOCTOR | RESET [event...]`
    pub(super) fn latency(&mut self, args: &[Bytes]) -> Reply {
        let (sub, rest) = subcommand(args);
        let latency = &mut self.stats.latency;

        match (sub.as_slice(), rest) {
            (b"DOCTOR", []) => bulk(self.latency_report()),
            (b"HISTOGRAM", names) => self.times(names),
            (b"LATEST", []) => Reply::Array(
                latency
                    .iter()
                    .map(|(event, series)| {
                        let (at, ms) = series.samples.back().copied().unwrap_or_default();
                        Reply::Array(vec![
                            bulk(event),
                            Reply::count(at),
                            Reply::count(ms),
                            Reply::count(series.max),
                            Reply::count(series.sum),
                            Reply::count(series.count),
                        ])
                    })
                    .collect(),
            ),
            (b"HISTORY", [event]) => {
                let series = latency.get(text(event).as_str());
                let samples = series.into_iter().flat_map(|s| &s.samples);
                let pair = |&(at, ms)| Reply::Array(vec![Reply::count(at), Reply::count(ms)]);
                Reply::Array(samples.map(pair).collect())
            }
            (b"GRAPH", [event]) => {
                let name = text(event);

                match latency.get(name.as_str()) {
                    Some(series) => bulk(series.graph(&name, now_ms() / 1000)),
                    None => error(format!("ERR No samples available for event '{name}'")),
                }
            }
            (b"RESET", events) => {
                let before = latency.len();

                if events.is_empty() {
                    latency.clear();
                } else {
                    latency.retain(|name, _| {
                        !events
                            .iter()
                            .any(|e| e.eq_ignore_ascii_case(name.as_bytes()))
                    });
                }

                Reply::count(before - latency.len())
            }
            _ => error("ERR LATENCY takes LATEST, HISTORY, GRAPH, HISTOGRAM, DOCTOR or RESET"),
        }
    }
}
