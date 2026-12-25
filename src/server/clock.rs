//! Time for a batch of commands, reading the clock once per command: the end of
//! one is the start of the next.

use std::time::Instant;

use crate::db::now_ms;

/// Time within a batch of commands.
pub(super) struct Clock {
    wall: u64,
    began: Instant,
    last: Instant,
}

impl Clock {
    pub fn new() -> Self {
        let began = Instant::now();
        Self {
            wall: now_ms(),
            began,
            last: began,
        }
    }

    /// Starts a batch, or discounts time spent outside commands.
    pub fn restart(&mut self) {
        *self = Self::new();
    }

    /// ms since the epoch, as of the current command's start.
    pub fn now_ms(&self) -> u64 {
        self.wall + self.last.duration_since(self.began).as_millis() as u64
    }

    /// Whether the last command ended at `time` or later.
    pub fn reached(&self, time: Instant) -> bool {
        self.last >= time
    }

    /// Ends a command, returning how long it took in microseconds.
    pub fn lap(&mut self) -> u64 {
        let end = Instant::now();
        let micros = end.duration_since(self.last).as_micros() as u64;
        self.last = end;
        micros
    }
}
