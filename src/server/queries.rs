//! What takes long of the `MD.*` commands, on threads of its own: a query reads a
//! whole document and may loop, and one that is stored is parsed as a whole. The
//! other clients are served meanwhile.
//!
//! The command runs on the loop like any other, up to where that begins, which
//! is then handed over. Its client waits until the loop is told that it is done:
//!
//! - A query has the document as it was when the command ran. What comes of it is
//!   the reply.
//! - `MD.SET` and `MD.APPEND` have changed nothing yet. They run again with the
//!   parsed document, all at once as any command does, and count as run then.
//!
//! In a transaction or a script, which nothing may come between, all of it is
//! done where it is.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::thread;
use std::time::Instant;

use mio::Waker;

use super::session::{Blocked, Querying};
use super::{ClientId, Store};
use crate::command::markdown::{Deferral, Job as Work, Outcome};
use crate::command::table::{Command, MarkdownCmd, Spec};
use crate::db::Bytes;
use crate::position::Offset;
use crate::resp::Reply;

/// More than a few would take the cores from the loop.
const MAX_THREADS: usize = 4;
/// As much as the main thread has: queries may nest deeply.
const STACK: usize = 8 * 1024 * 1024;
/// Documents held for what has not ended, past which it is done on the loop
/// again. They may have been replaced since, and are then held only here.
const MAX_HELD: usize = 256 * 1024 * 1024;

struct Job {
    client: ClientId,
    number: u64,
    work: Work,
    /// Whether its client is still there.
    wanted: Weak<()>,
}

struct Done {
    client: ClientId,
    number: u64,
    /// Bytes of the document it was for.
    size: usize,
    outcome: Outcome,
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
    /// Parsed documents, whose commands wait for the end of a pause.
    paused: VecDeque<Done>,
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
                        let size = job.work.size();
                        let outcome = if wanted {
                            job.work.run()
                        } else {
                            Outcome::Parsed(None)
                        };
                        let done = Done {
                            client: job.client,
                            number: job.number,
                            size,
                            outcome,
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
    /// Lets the command about to run leave what takes long to a thread, if it has
    /// any and there is room.
    pub(super) fn offer_deferral(&mut self, id: ClientId, spec: &Spec) {
        let Command::Markdown(command) = spec.command else {
            return;
        };
        let writes = match command {
            MarkdownCmd::Query => false,
            MarkdownCmd::Set | MarkdownCmd::Append => true,
            _ => return,
        };
        // Its key could be sent to another server before it runs again.
        let moving = (self.cluster.as_ref()).is_some_and(|c| !c.view.moving.is_empty());

        if self.queries.held >= MAX_HELD || (writes && moving) {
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

    /// Hands over what the command just run has left, and makes its client wait.
    /// Returns `false` if it left none.
    pub(super) fn start_query(&mut self, id: ClientId, spec: &Spec, args: &[Bytes]) -> bool {
        let db = self.db_of(id);
        let Deferral::Taken(work) = std::mem::take(&mut self.dbs[db].deferral) else {
            return false;
        };
        let (Some(threads), Some(session)) = (&self.queries.threads, self.sessions.get_mut(&id))
        else {
            return false;
        };

        self.queries.last += 1;
        self.queries.held += work.size();
        let number = self.queries.last;
        let wanted = Arc::new(());
        let watched = Arc::downgrade(&wanted);
        session.blocked = Some(Blocked {
            spec: *spec,
            args: args.to_vec(),
            // For a cluster to tell when they are served elsewhere.
            keys: match work {
                Work::Query(_) => Vec::new(),
                Work::Parse(_) => spec.keys(args).map(<[u8]>::to_vec).collect(),
            },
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
            work,
            wanted: watched,
        };
        // They end only when this is dropped.
        threads.jobs.send(job).expect("the query threads stopped");
        true
    }

    /// Whether the client waits for a thread, which will end by itself.
    pub(super) fn is_querying(&self, id: ClientId) -> bool {
        self.query_of(id).is_some()
    }

    fn query_of(&self, id: ClientId) -> Option<u64> {
        let blocked = self.sessions.get(&id)?.blocked.as_ref()?;
        blocked.query.as_ref().map(|q| q.number)
    }

    /// Goes on with the commands whose work on a thread has ended.
    pub(super) fn finish_queries(&mut self) {
        let Some(threads) = &self.queries.threads else {
            return;
        };
        let mut ended = std::mem::take(&mut self.queries.paused);

        for done in threads.done.try_iter() {
            self.queries.held -= done.size;
            ended.push_back(done);
        }

        for done in ended {
            // Its client may be gone, or was told something else.
            if self.query_of(done.client) != Some(done.number) {
                continue;
            }

            if matches!(done.outcome, Outcome::Parsed(_)) && self.is_paused() {
                self.queries.paused.push_back(done);
                continue;
            }

            self.finish(done);
        }
    }

    fn finish(&mut self, done: Done) {
        let id = done.client;
        let Some(blocked) = self.unblock(id) else {
            return;
        };
        let (spec, args) = (blocked.spec, blocked.args);
        let began = Instant::now();

        let (reply, hold) = match done.outcome {
            Outcome::Reply(reply) => {
                let hold = blocked.query.and_then(|q| q.hold);
                (self.shaped(id, spec.command, &args, reply), hold)
            }
            Outcome::Parsed(document) => {
                let deferral = document.map_or(Deferral::Refused, Deferral::Parsed);
                self.run_again(id, &spec, &args, deferral)
            }
        };

        let micros = done.micros + began.elapsed().as_micros() as u64;
        let timed = self.config.slower_than.is_some() || self.config.latency_threshold.is_some();
        self.stats.count(&spec, timed.then_some(micros));

        if matches!(reply, Reply::Error(_)) {
            self.stats.fail(&spec);
        }

        self.stats.count_error(&reply);
        let micros = if timed { micros } else { 0 };
        self.note_outliers(id, &spec, &args, Some(&reply), micros);

        if let Some(offset) = hold {
            self.blocking.holds.insert(id, offset);
        }

        self.blocking.replies.push((id, reply));
    }

    /// Runs a command that had left its document to be parsed, if it still may.
    /// Returns the offset its reply must wait for, too.
    fn run_again(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
        deferral: Deferral,
    ) -> (Reply, Option<Offset>) {
        let db = self.db_of(id);
        let before = self.position();
        let noted = self.unsynced.noted;
        self.clock.restart();
        self.running = Some(id);

        // Much may have changed since it was first asked.
        let allowed = self
            .check_access(id, spec, args)
            .and_then(|()| self.route(id, spec, args))
            .and_then(|()| self.check_memory(spec));
        let reply = match allowed {
            Ok(()) => {
                self.dbs[db].deferral = deferral;
                let reply = self.run_on_data(db, spec, args);
                // An error may have left it there.
                self.dbs[db].deferral = Deferral::Refused;
                self.shaped(id, spec.command, args, reply)
            }
            Err(refused) => refused,
        };

        self.note_writes(id, before);
        let hold = self.hold_for(spec, args, noted);
        self.serve_blocked();
        self.running = None;
        (reply, hold)
    }
}
