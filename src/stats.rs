//! Counters and the slow command log.

use std::collections::VecDeque;

use crate::command::table::{COMMANDS, Spec};
use crate::db::now_ms;

/// Arguments and bytes per argument kept in the slow log.
const MAX_ARGS: usize = 32;
const MAX_ARG: usize = 128;

/// One entry of the slow log.
pub struct Slow {
    /// Position in the log, ever increasing.
    pub id: u64,
    /// When it ran, in ms.
    pub at: u64,
    /// How long it took, in microseconds.
    pub micros: u64,
    /// The command, possibly shortened.
    pub args: Vec<Vec<u8>>,
    /// The client's address.
    pub addr: String,
    /// The client's name.
    pub name: String,
}

/// Counters for `INFO`.
#[derive(Default)]
pub struct Stats {
    /// When the server started, in ms.
    pub started: u64,
    /// Connections accepted.
    pub connections: u64,
    /// Connections refused at `maxclients`.
    pub rejected: u64,
    /// Replicas given all the data.
    pub sync_full: u64,
    /// Replicas given only what they had missed.
    pub sync_partial: u64,
    /// Commands processed.
    pub commands: u64,
    /// Keys evicted.
    pub evicted: u64,
    /// Calls and microseconds, indexed like `COMMANDS`.
    per_command: Vec<(u64, u64)>,
    /// Newest first.
    pub slow: VecDeque<Slow>,
    next_slow: u64,
}

/// The part of `args` worth keeping, without any password.
pub fn summarize(command: &str, args: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let secret_from = match command {
        "AUTH" | "HELLO" => 1,
        "ACL" => 3,
        "CONFIG" if args.iter().any(|a| a.eq_ignore_ascii_case(b"requirepass")) => 2,
        _ => usize::MAX,
    };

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
            per_command: vec![(0, 0); COMMANDS.len()],
            ..Self::default()
        }
    }

    /// Counts one call of a command.
    pub fn count(&mut self, spec: &Spec, micros: u64) {
        self.commands += 1;
        let entry = &mut self.per_command[spec.index];
        entry.0 += 1;
        entry.1 += micros;
    }

    /// Name, calls and microseconds of each command called.
    pub fn commands_called(&self) -> impl Iterator<Item = (&'static str, u64, u64)> {
        COMMANDS
            .iter()
            .zip(&self.per_command)
            .filter(|(_, (calls, _))| *calls > 0)
            .map(|(spec, &(calls, micros))| (spec.name, calls, micros))
    }

    /// Adds to the slow log, keeping at most `keep` entries.
    pub fn add_slow(&mut self, mut slow: Slow, keep: usize) {
        slow.id = self.next_slow;
        self.next_slow += 1;
        self.slow.push_front(slow);
        self.slow.truncate(keep);
    }

    /// Zeroes the counters.
    pub fn reset(&mut self) {
        self.connections = 0;
        self.rejected = 0;
        self.commands = 0;
        self.evicted = 0;
        self.per_command.fill((0, 0));
    }
}
