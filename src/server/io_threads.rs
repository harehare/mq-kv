//! Threads that read from sockets and write to them, so that more than one core
//! does. With TLS that is also where bytes are decrypted and encrypted.
//!
//! Commands run on the loop's thread alone. In each turn it lays out the
//! connections that are ready in small batches, which whoever is free takes. It
//! runs the commands of those that come back, lays them out again for their
//! replies to be written, and goes on until it has all of them back: nothing
//! outside of that turn ever sees a connection that is away. When it has nothing
//! to run it takes a batch itself, so it never waits for a thread to wake up.

use std::collections::VecDeque;
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::connection::Connection;
use crate::resp::BulkLimit;

/// Boxed, as they go back and forth between these and the map of the loop.
pub(super) type Connections = Vec<Box<Connection>>;

/// Connections taken at once. More would leave the loop waiting for the last
/// ones, and fewer would be taken more often than it is worth.
const BATCH: usize = 4;
/// How long a thread looks for more to do before it sleeps, as waking it takes
/// long. In a busy server the next turn comes sooner.
const AWAKE: Duration = Duration::from_micros(50);

/// What to do with connections.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Work {
    /// Also parses what was read, with no argument longer than this.
    Read(BulkLimit),
    Write,
}

pub(super) struct Batch {
    pub(super) work: Work,
    pub(super) connections: Connections,
}

impl Batch {
    fn run(&mut self, chunk: &mut [u8]) {
        for connection in &mut self.connections {
            match self.work {
                Work::Read(longest) => connection.read_ahead(chunk, longest),
                Work::Write => connection.write_ahead(),
            }
        }
    }
}

#[derive(Default)]
struct Queue {
    batches: VecDeque<Batch>,
    /// Threads that have to be woken to see that there are some.
    asleep: usize,
    /// The threads are to end.
    ended: bool,
}

#[derive(Default)]
struct Shared {
    queue: Mutex<Queue>,
    /// How many batches there are, to look without the lock.
    left: AtomicUsize,
    more: Condvar,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take_from(&self, queue: &mut Queue) -> Option<Batch> {
        let batch = queue.batches.pop_front();
        self.left.store(queue.batches.len(), Ordering::Release);
        batch
    }

    /// The next batch, if one is there.
    fn take(&self) -> Option<Batch> {
        if self.left.load(Ordering::Acquire) == 0 {
            return None;
        }

        self.take_from(&mut self.lock())
    }

    /// The next batch, once there is one. `None` once the thread is to end.
    fn wait(&self) -> Option<Batch> {
        if let Some(batch) = spin(|| self.take()) {
            return Some(batch);
        }

        let mut queue = self.lock();

        loop {
            if queue.ended {
                return None;
            }

            if let Some(batch) = self.take_from(&mut queue) {
                return Some(batch);
            }

            queue.asleep += 1;
            queue = self
                .more
                .wait(queue)
                .unwrap_or_else(PoisonError::into_inner);
            queue.asleep -= 1;
        }
    }

    fn add(&self, batches: impl Iterator<Item = Batch>) {
        let mut queue = self.lock();
        queue.batches.extend(batches);
        let left = queue.batches.len();
        self.left.store(left, Ordering::Release);
        // One is left for the loop itself.
        let wake = queue.asleep.min(left.saturating_sub(1));
        drop(queue);

        for _ in 0..wake {
            self.more.notify_one();
        }
    }
}

/// Asks `take` again and again, but not for long.
fn spin<T>(mut take: impl FnMut() -> Option<T>) -> Option<T> {
    let began = Instant::now();

    loop {
        for _ in 0..64 {
            if let Some(taken) = take() {
                return Some(taken);
            }

            std::hint::spin_loop();
        }

        if began.elapsed() >= AWAKE {
            return None;
        }
    }
}

/// Takes a batch that a thread is done with, without sleeping if that is soon.
fn take_back(done: &Receiver<Batch>) -> Batch {
    let soon = spin(|| match done.try_recv() {
        Ok(batch) => Some(batch),
        Err(TryRecvError::Empty) => None,
        // `recv` tells of it.
        Err(TryRecvError::Disconnected) => None,
    });
    // They end only when told to.
    soon.unwrap_or_else(|| done.recv().expect("the I/O threads stopped"))
}

pub(super) struct IoThreads {
    shared: Arc<Shared>,
    done: Receiver<Batch>,
    /// Batches laid out and not returned yet.
    away: usize,
    threads: Vec<JoinHandle<()>>,
}

fn work(shared: &Shared, done: &Sender<Batch>, chunk: usize) {
    let mut chunk = vec![0; chunk];

    while let Some(mut batch) = shared.wait() {
        batch.run(&mut chunk);

        if done.send(batch).is_err() {
            return;
        }
    }
}

impl IoThreads {
    /// Starts one thread fewer than `threads`, the loop's own being one. Each
    /// reads up to `chunk` bytes at once.
    pub(super) fn start(threads: NonZeroUsize, chunk: usize) -> io::Result<Option<Self>> {
        if threads.get() == 1 {
            return Ok(None);
        }

        let (finished, done) = channel();
        let mut io = Self {
            shared: Arc::default(),
            done,
            away: 0,
            threads: Vec::new(),
        };

        for number in 1..threads.get() {
            let (shared, finished) = (io.shared.clone(), finished.clone());
            let thread = thread::Builder::new()
                .name(format!("io-{number}"))
                .spawn(move || work(&shared, &finished, chunk))?;
            io.threads.push(thread);
        }

        Ok(Some(io))
    }

    /// Whether `count` connections are worth laying out.
    pub(super) fn is_worth(count: usize) -> bool {
        count > BATCH
    }

    /// Has `work` done on all of `connections`, which `next` then returns.
    pub(super) fn lay_out(&mut self, work: Work, connections: Connections) {
        let count = connections.len().div_ceil(BATCH);
        let mut connections = connections.into_iter();
        let batches = (0..count).map(|_| Batch {
            work,
            connections: connections.by_ref().take(BATCH).collect(),
        });
        self.shared.add(batches);
        self.away += count;
    }

    /// The next batch that is done, which may be done here. `None` once all have
    /// been returned.
    pub(super) fn next(&mut self, chunk: &mut [u8]) -> Option<Batch> {
        self.away = self.away.checked_sub(1)?;

        if let Ok(batch) = self.done.try_recv() {
            return Some(batch);
        }

        if let Some(mut batch) = self.shared.take() {
            batch.run(chunk);
            return Some(batch);
        }

        Some(take_back(&self.done))
    }
}

impl Drop for IoThreads {
    fn drop(&mut self) {
        self.shared.lock().ended = true;
        self.shared.more.notify_all();

        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}
