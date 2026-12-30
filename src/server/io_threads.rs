//! Threads that write replies to sockets, so that more than one core does.
//!
//! The loop does not wait for them. It hands one the bytes of a connection and a
//! share of its socket, goes on, and is woken when they come back. A connection
//! has at most one such write out, so replies stay in order.

use std::io::{self, ErrorKind, Write};
use std::num::NonZeroUsize;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

use mio::net::TcpStream;
use mio::{Token, Waker};

struct Job {
    token: Token,
    stream: Arc<TcpStream>,
    bytes: Vec<u8>,
}

/// What came of a write.
pub(super) struct Done {
    pub(super) token: Token,
    pub(super) bytes: Vec<u8>,
    /// How many of them the socket took.
    pub(super) written: usize,
    pub(super) failed: bool,
}

pub(super) struct IoThreads {
    /// `None` once the threads are to end.
    jobs: Option<Sender<Job>>,
    done: Receiver<Done>,
    threads: Vec<JoinHandle<()>>,
}

/// Writes until the socket takes no more.
fn write(job: Job) -> Done {
    let mut written = 0;
    let mut failed = false;

    while written < job.bytes.len() {
        match (&*job.stream).write(&job.bytes[written..]) {
            Ok(0) => failed = true,
            Ok(n) => written += n,
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(_) => failed = true,
        }

        if failed {
            break;
        }
    }

    Done {
        token: job.token,
        bytes: job.bytes,
        written,
        failed,
    }
}

impl IoThreads {
    /// Starts one thread fewer than `threads`, the loop's own being one.
    pub(super) fn start(threads: NonZeroUsize, waker: &Arc<Waker>) -> io::Result<Option<Self>> {
        if threads.get() == 1 {
            return Ok(None);
        }

        let (jobs, to_do) = channel::<Job>();
        let (finished, done) = channel();
        // Whichever thread is free takes the next job.
        let to_do = Arc::new(Mutex::new(to_do));
        let threads = (1..threads.get())
            .map(|number| {
                let (to_do, finished, waker) = (to_do.clone(), finished.clone(), waker.clone());
                thread::Builder::new()
                    .name(format!("io-{number}"))
                    .spawn(move || {
                        loop {
                            let next = to_do.lock().unwrap_or_else(PoisonError::into_inner).recv();
                            let Ok(job) = next else {
                                return;
                            };

                            // The loop sees it at its next turn if this fails.
                            if finished.send(write(job)).is_ok() {
                                let _ = waker.wake();
                            }
                        }
                    })
            })
            .collect::<io::Result<_>>()?;
        Ok(Some(Self {
            jobs: Some(jobs),
            done,
            threads,
        }))
    }

    pub(super) fn write(&self, token: Token, stream: Arc<TcpStream>, bytes: Vec<u8>) {
        let job = Job {
            token,
            stream,
            bytes,
        };

        if let Some(jobs) = &self.jobs {
            // They end only when this is dropped.
            jobs.send(job).expect("the I/O threads stopped");
        }
    }

    /// The writes that have ended since this was last asked.
    pub(super) fn done(&self) -> Vec<Done> {
        self.done.try_iter().collect()
    }
}

impl Drop for IoThreads {
    /// Lets what was handed over be written first.
    fn drop(&mut self) {
        self.jobs = None;

        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}
