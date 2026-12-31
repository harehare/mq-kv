//! Counters, the command logs and the latency monitor.

use std::collections::{BTreeMap, VecDeque};

use crate::command::table::{COMMANDS, Command, ConnectionCmd, KeyCmd, ServerCmd, Spec};
use crate::db::DbIndex;
use crate::db::now_ms;
use crate::histogram::Histogram;
use crate::resp::Reply;

/// Arguments and bytes per argument kept in the slow log.
const MAX_ARGS: usize = 32;
const MAX_ARG: usize = 128;
/// Codes of errors counted, and how long one may be: a script can make them up.
const MAX_CODES: usize = 128;
const MAX_CODE: usize = 64;

/// What a command was logged for.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LogKind {
    /// It took long. This is the slow log.
    Slow,
    /// It was sent with many bytes.
    LargeRequest,
    /// It was answered with many bytes.
    LargeReply,
}

impl LogKind {
    /// The name `COMMANDLOG` knows it by.
    pub fn parse(name: &[u8]) -> Option<Self> {
        match name.to_ascii_lowercase().as_slice() {
            b"slow" => Some(Self::Slow),
            b"large-request" => Some(Self::LargeRequest),
            b"large-reply" => Some(Self::LargeReply),
            _ => None,
        }
    }
}

/// One entry of a command log.
pub struct Entry {
    /// Position in the log, ever increasing.
    pub id: u64,
    /// When it ran, in ms.
    pub at: u64,
    /// What put it there: microseconds, or bytes.
    pub value: u64,
    /// The command, possibly shortened.
    pub args: Vec<Vec<u8>>,
    /// The client's address.
    pub addr: String,
    /// The client's name.
    pub name: String,
}

/// The latest entries of one kind.
#[derive(Default)]
pub struct CommandLog {
    /// Newest first.
    pub entries: VecDeque<Entry>,
    next: u64,
}

/// Samples of one event kept by the latency monitor.
const SAMPLES: usize = 160;

/// Times something took at least `latency-monitor-threshold`.
#[derive(Default)]
pub struct Latency {
    /// The second, and the longest in it in ms; oldest first.
    pub samples: VecDeque<(u64, u64)>,
    /// The longest ever, in ms.
    pub max: u64,
    /// All of them together, in ms.
    pub sum: u64,
    /// How many there were.
    pub count: u64,
}

impl Latency {
    /// `LATENCY GRAPH`: the samples as columns, oldest first, each with how long
    /// ago it was written downwards under it. `now` is in seconds.
    pub fn graph(&self, event: &str, now: u64) -> String {
        const COLUMNS: usize = 80;
        const ROWS: u64 = 4;
        // From the bottom of a row to its top.
        const SHADES: [char; 3] = ['_', 'o', '#'];
        const STEPS: u64 = ROWS * SHADES.len() as u64;

        let values = || self.samples.iter().map(|&(_, ms)| ms);
        let (low, high) = (values().min().unwrap_or(0), values().max().unwrap_or(0));
        let range = (high - low).max(1);
        let mut out = format!(
            "{event} - high {high} ms, low {low} ms (all time high {} ms)\n{}\n",
            self.max,
            "-".repeat(COLUMNS)
        );
        let samples: Vec<(u64, u64)> = self.samples.iter().copied().collect();

        for (n, chunk) in samples.chunks(COLUMNS).enumerate() {
            if n > 0 {
                out.push('\n');
            }

            for row in 0..ROWS {
                // Shades below this row.
                let below = (ROWS - row - 1) * SHADES.len() as u64;
                out.extend(chunk.iter().map(|&(_, ms)| {
                    let step = ((ms - low) * STEPS / range).min(STEPS - 1);

                    match step.checked_sub(below) {
                        None => ' ',
                        Some(at) => SHADES.get(at as usize).copied().unwrap_or('|'),
                    }
                }));
                out.push('\n');
            }

            let ages: Vec<Vec<char>> = chunk
                .iter()
                .map(|&(at, _)| age(now.saturating_sub(at)).chars().collect())
                .collect();
            // Under a blank row.
            out.push_str(&" ".repeat(chunk.len()));
            out.push('\n');

            for row in 0..ages.iter().map(Vec::len).max().unwrap_or(0) {
                out.extend(ages.iter().map(|a| a.get(row).copied().unwrap_or(' ')));
                out.push('\n');
            }
        }

        out
    }
}

/// A time gone by, in the largest unit there is one of.
fn age(seconds: u64) -> String {
    match seconds {
        ..60 => format!("{seconds}s"),
        60..3600 => format!("{}m", seconds / 60),
        3600..86_400 => format!("{}h", seconds / 3600),
        _ => format!("{}d", seconds / 86_400),
    }
}

/// How fast a counter goes up.
#[derive(Default)]
pub struct Rate {
    /// When it was looked at last, in ms, and what it was.
    last: Option<(u64, u64)>,
    /// Per second, between the last two looks.
    pub per_second: u64,
}

impl Rate {
    /// Looks at the counter, which is at `count`. Looks less than a second apart
    /// are left out.
    pub fn look(&mut self, now: u64, count: u64) {
        let Some((at, before)) = self.last else {
            self.last = Some((now, count));
            return;
        };
        let elapsed = now.saturating_sub(at);

        if elapsed >= 1000 {
            self.per_second = count.saturating_sub(before).saturating_mul(1000) / elapsed;
            self.last = Some((now, count));
        }
    }
}

/// The calls of one command.
#[derive(Default)]
pub struct Calls {
    /// How many there were.
    pub count: u64,
    /// How long they took together, in microseconds.
    pub micros: u64,
    /// Those refused before running, which are not among `count`.
    pub rejected: u64,
    /// Those of `count` that replied an error.
    pub failed: u64,
    /// How long each took, from the first that was timed.
    pub times: Option<Box<Histogram>>,
}

/// Refusals by ACL rules, by what was asked for.
#[derive(Default)]
pub struct Denied {
    /// A wrong name or password.
    pub auth: u64,
    /// A command.
    pub command: u64,
    /// A key.
    pub key: u64,
    /// A channel.
    pub channel: u64,
    /// A database.
    pub database: u64,
}

/// Counters for `INFO`.
#[derive(Default)]
pub struct Stats {
    /// When the server started, in ms.
    pub started: u64,
    /// Connections closed to save memory.
    pub evicted_clients: u64,
    /// Refusals by ACL rules.
    pub denied: Denied,
    /// Connections closed for leaving too much to be sent.
    pub output_overflows: u64,
    /// Connections closed for sending more than is held.
    pub query_overflows: u64,
    /// Times that a client or replica was read from.
    pub reads: u64,
    /// Times that what was waiting for one was written.
    pub writes: u64,
    /// Bytes written to replicas.
    pub net_repl_output: u64,
    /// Connections accepted.
    pub connections: u64,
    /// Connections refused at `maxclients`.
    pub rejected: u64,
    /// Replicas given all the data.
    pub sync_full: u64,
    /// Replicas given only what they had missed.
    pub sync_partial: u64,
    /// The most memory in use when looked at.
    pub peak_memory: usize,
    /// Commands run per second, lately.
    pub rate: Rate,
    /// Bytes read from clients and replicas.
    pub net_input: u64,
    /// Bytes written to them.
    pub net_output: u64,
    /// The same per second, lately.
    pub input_rate: Rate,
    /// Bytes written per second, lately.
    pub output_rate: Rate,
    /// Errors replied.
    pub errors: u64,
    /// The same, by the code that they start with.
    pub errors_by_code: BTreeMap<String, u64>,
    /// Commands processed.
    pub commands: u64,
    /// Keys evicted.
    pub evicted: u64,
    /// Indexed like `COMMANDS`.
    per_command: Vec<Calls>,
    logs: [CommandLog; 3],
    /// By the name of the event.
    pub latency: BTreeMap<&'static str, Latency>,
}

/// From which argument on there may be a password.
fn secret_from(command: Command, args: &[Vec<u8>]) -> usize {
    match command {
        Command::Connection(ConnectionCmd::Auth | ConnectionCmd::Hello) => 1,
        Command::Server(ServerCmd::Acl) => 3,
        Command::Server(ServerCmd::Config)
            if args.iter().any(|a| a.eq_ignore_ascii_case(b"requirepass")) =>
        {
            2
        }
        Command::Keys(KeyCmd::Migrate) => {
            let mut options = args.iter().skip(6);
            let auth = options
                .position(|a| a.eq_ignore_ascii_case(b"AUTH") || a.eq_ignore_ascii_case(b"AUTH2"));
            auth.map_or(usize::MAX, |at| 6 + at + 1)
        }
        _ => usize::MAX,
    }
}

/// The line `MONITOR` shows for a command.
pub fn monitor_line(
    micros: u128,
    db: DbIndex,
    addr: &str,
    spec: &Spec,
    args: &[Vec<u8>],
) -> String {
    let secret = secret_from(spec.command, args);
    let mut line = format!(
        "{}.{:06} [{db} {addr}]",
        micros / 1_000_000,
        micros % 1_000_000
    );

    for (i, arg) in args.iter().enumerate() {
        let arg: &[u8] = if i >= secret { b"(redacted)" } else { arg };
        line.push_str(" \"");

        for &byte in arg {
            match byte {
                b'\\' | b'"' => {
                    line.push('\\');
                    line.push(char::from(byte));
                }
                b'\n' => line.push_str("\\n"),
                b'\r' => line.push_str("\\r"),
                b'\t' => line.push_str("\\t"),
                0x07 => line.push_str("\\a"),
                0x08 => line.push_str("\\b"),
                b' '..=b'~' => line.push(char::from(byte)),
                _ => line.push_str(&format!("\\x{byte:02x}")),
            }
        }

        line.push('"');
    }

    line
}

/// The part of `args` worth keeping, without any password.
pub fn summarize(spec: &Spec, args: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let secret_from = secret_from(spec.command, args);

    args.iter()
        .take(MAX_ARGS)
        .enumerate()
        .map(|(i, a)| {
            if i >= secret_from {
                b"(redacted)".to_vec()
            } else {
                a[..a.len().min(MAX_ARG)].to_vec()
            }
        })
        .collect()
}

impl Stats {
    /// Zeroed counters starting now.
    pub fn new() -> Self {
        Self {
            started: now_ms(),
            per_command: COMMANDS.iter().map(|_| Calls::default()).collect(),
            ..Self::default()
        }
    }

    /// Counts a reply if it is an error.
    pub fn count_error(&mut self, reply: &Reply) {
        let Reply::Error(message) = reply else {
            return;
        };
        self.errors += 1;
        let code = message.split(' ').next().unwrap_or_default();

        if let Some(count) = self.errors_by_code.get_mut(code) {
            *count += 1;
        } else if code.len() <= MAX_CODE && self.errors_by_code.len() < MAX_CODES {
            self.errors_by_code.insert(code.into(), 1);
        }
    }

    /// Counts one call of a command, which took `micros` if it was timed.
    pub fn count(&mut self, spec: &Spec, micros: Option<u64>) {
        self.commands += 1;
        let calls = &mut self.per_command[spec.index];
        calls.count += 1;

        if let Some(micros) = micros {
            calls.micros += micros;
            calls.times.get_or_insert_default().add(micros);
        }
    }

    /// Counts a command refused before it ran.
    pub fn reject(&mut self, spec: &Spec) {
        self.per_command[spec.index].rejected += 1;
    }

    /// Counts a call that replied an error.
    pub fn fail(&mut self, spec: &Spec) {
        self.per_command[spec.index].failed += 1;
    }

    /// Each command called or refused, by its name in lower case.
    pub fn commands_called(&self) -> impl Iterator<Item = (String, &Calls)> {
        let all = COMMANDS.iter().zip(&self.per_command);
        all.filter(|(_, calls)| calls.count > 0 || calls.rejected > 0)
            .map(|(spec, calls)| (spec.name.to_lowercase(), calls))
    }

    /// The log of `kind`.
    pub fn log(&mut self, kind: LogKind) -> &mut CommandLog {
        &mut self.logs[kind as usize]
    }

    /// Adds to a command log, keeping at most `keep` entries.
    pub fn add_entry(&mut self, kind: LogKind, mut entry: Entry, keep: usize) {
        let log = self.log(kind);
        entry.id = log.next;
        log.next += 1;
        log.entries.push_front(entry);
        log.entries.truncate(keep);
    }

    /// Notes that `event` took `ms` in the second `at`.
    pub fn add_latency(&mut self, event: &'static str, at: u64, ms: u64) {
        let series = self.latency.entry(event).or_default();
        series.max = series.max.max(ms);
        series.sum += ms;
        series.count += 1;

        match series.samples.back_mut() {
            Some((second, longest)) if *second == at => *longest = (*longest).max(ms),
            _ => {
                if series.samples.len() == SAMPLES {
                    series.samples.pop_front();
                }

                series.samples.push_back((at, ms));
            }
        }
    }

    /// Zeroes the counters.
    pub fn reset(&mut self) {
        self.connections = 0;
        self.rejected = 0;
        self.commands = 0;
        self.net_input = 0;
        self.net_output = 0;
        self.evicted = 0;
        self.errors = 0;
        self.errors_by_code.clear();
        self.per_command.fill_with(Calls::default);
    }
}

#[cfg(test)]
mod graph_tests {
    use super::*;

    /// The drawing is what Valkey 9.2.2 made of the same delays.
    #[test]
    fn a_graph_is_drawn_as_valkey_draws_it() {
        let latency = Latency {
            samples: [(993, 110), (995, 760), (997, 1310), (999, 410)].into(),
            max: 1310,
            ..Default::default()
        };
        let rule = "-".repeat(80);
        let expected = format!(
            "command - high 1310 ms, low 110 ms (all time high 1310 ms)\n{rule}\n  # \n _| \n ||_\n_|||\n    \n7531\nssss\n"
        );
        assert_eq!(latency.graph("command", 1000), expected);
    }
}
