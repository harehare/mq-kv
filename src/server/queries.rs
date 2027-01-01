//! `MD.QUERY` on threads of its own: a query reads a whole document and may loop,
//! so the other clients are served meanwhile.
//!
//! The command runs on the loop like any other, but for the query itself, which
//! is handed over with the document as it is then. Its client waits, and gets the
//! reply once the loop is told of it. In a transaction or a script, which nothing
//! may come between, the query runs where it is.

use std::num::NonZeroUsize;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::thread;
use std::time::Instant;

use mio::Waker;

use super::session::{Blocked, Querying};
use super::{ClientId, Store};
use crate::command::markdown::{Deferral, Query};
use crate::command::table::{Command, MarkdownCmd, Spec};
use crate::db::Bytes;
use crate::resp::Reply;

/// More than a few would take the cores from the loop.
const MAX_THREADS: usize = 4;
/// As much as the main thread has: queries may nest deeply.
const STACK: usize = 8 * 1024 * 1024;
/// Documents held for queries that have not ended, past which queries run on the
/// loop again. They may have been replaced since, and are then held only here.
const MAX_HELD: usize = 256 * 1024 * 1024;

struct Job {
    client: ClientId,
    number: u64,
    query: Query,
    /// Whether its client is still there.
    wanted: Weak<()>,
}

struct Done {
    client: ClientId,
    number: u64,
    /// Bytes of the document it was for.
    size: usize,
    reply: Reply,
    micros: u64,
}

struct Threads {
    /// They end once this is dropped.
    jobs: Sender<Job>,
    done: Receiver<Done>,
}

/// The queries under way.
#[derive(Default)]
pub(super) struct Queries {
    /// Started by the first query.
    threads: Option<Threads>,
    /// The number the last one got, so that a reply is not taken for that to a
    /// later query of the same client.
    last: u64,
    /// Bytes of the documents they are for.
    held: usize,
}

fn start(waker: &Arc<Waker>) -> Option<Threads> {
    let (jobs, to_do) = channel::<Job>();
    let (finished, done) = channel();
    // Whichever thread is free takes the next one.
    let to_do = Arc::new(Mutex::new(to_do));
    let cores = thread::available_parallelism().map_or(1, NonZeroUsize::get);
    let wanted = (cores - 1).clamp(1, MAX_THREADS);

    let started = (1..=wanted)
        .filter(|number| {
            let (to_do, finished, waker) = (to_do.clone(), finished.clone(), waker.clone());
            thread::Builder::new()
                .name(format!("query-{number}"))
                .stack_size(STACK)
                .spawn(move || {
                    loop {
                        let next = to_do.lock().unwrap_or_else(PoisonError::into_inner).recv();
                        let Ok(job) = next else {
                            return;
                        };
                        let began = Instant::now();
                        let wanted = job.wanted.strong_count() > 0;
                        let reply = if wanted { job.query.run() } else { Reply::Null };
                        let done = Done {
                            client: job.client,
                            number: job.number,
                            size: job.query.size(),
                            reply,
                            micros: began.elapsed().as_micros() as u64,
                        };

                        if finished.send(done).is_err() {
                            return;
                        }

                        // The loop sees it at its next turn if this fails.
                        let _ = waker.wake();
                    }
                })
                .is_ok()
        })
        .count();

    (started > 0).then_some(Threads { jobs, done })
}

impl Store {
    /// Lets the command about to run leave its query to a thread, if it has one
    /// and there is room.
    pub(super) fn offer_deferral(&mut self, id: ClientId, spec: &Spec) {
        if spec.command != Command::Markdown(MarkdownCmd::Query) || self.queries.held >= MAX_HELD {
            return;
        }

        if self.queries.threads.is_none() {
            self.queries.threads = self.waker.as_ref().and_then(start);
        }

        if self.queries.threads.is_some() {
            let db = self.db_of(id);
            self.dbs[db].deferral = Deferral::Offered;
        }
    }

    /// Hands over the query that the command just run has left, and makes its
    /// client wait. Returns `false` if it left none.
    pub(super) fn start_query(&mut self, id: ClientId, spec: &Spec, args: &[Bytes]) -> bool {
        let db = self.db_of(id);
        let Deferral::Taken(query) = std::mem::take(&mut self.dbs[db].deferral) else {
            return false;
        };
        let (Some(threads), Some(session)) = (&self.queries.threads, self.sessions.get_mut(&id))
        else {
            return false;
        };

        self.queries.last += 1;
        self.queries.held += query.size();
        let number = self.queries.last;
        let wanted = Arc::new(());
        let watched = Arc::downgrade(&wanted);
        session.blocked = Some(Blocked {
            spec: *spec,
            args: args.to_vec(),
            keys: Vec::new(),
            empty: Reply::Null,
            wait: None,
            query: Some(Querying {
                number,
                _wanted: wanted,
                // What it read may not be on the replicas yet.
                hold: self.hold.take(),
            }),
            deadline: None,
            retry: None,
        });
        let job = Job {
            client: id,
            number,
            query,
            wanted: watched,
        };
        // They end only when this is dropped.
        threads.jobs.send(job).expect("the query threads stopped");
        true
    }

    /// Whether the client waits for a query, which will end by itself.
    pub(super) fn is_querying(&self, id: ClientId) -> bool {
        self.query_of(id).is_some()
    }

    fn query_of(&self, id: ClientId) -> Option<u64> {
        let blocked = self.sessions.get(&id)?.blocked.as_ref()?;
        blocked.query.as_ref().map(|q| q.number)
    }

    /// Passes on the replies of the queries that have ended.
    pub(super) fn finish_queries(&mut self) {
        let Some(threads) = &self.queries.threads else {
            return;
        };

        for done in threads.done.try_iter().collect::<Vec<_>>() {
            self.queries.held -= done.size;
            let id = done.client;

            // Its client may be gone, or was told something else.
            if self.query_of(id) != Some(done.number) {
                continue;
            }

            let Some(blocked) = self.unblock(id) else {
                continue;
            };
            let spec = blocked.spec;
            let reply = self.shaped(id, spec.command, &blocked.args, done.reply);
            let timed =
                self.config.slower_than.is_some() || self.config.latency_threshold.is_some();
            self.stats.count(&spec, timed.then_some(done.micros));

            if matches!(reply, Reply::Error(_)) {
                self.stats.fail(&spec);
            }

            self.stats.count_error(&reply);
            let micros = if timed { done.micros } else { 0 };
            self.note_outliers(id, &spec, &blocked.args, Some(&reply), micros);

            if let Some(offset) = blocked.query.and_then(|q| q.hold) {
                self.blocking.holds.insert(id, offset);
            }

            self.blocking.replies.push((id, reply));
        }
    }
}
