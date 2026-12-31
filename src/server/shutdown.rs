//! `SHUTDOWN`, and the same asked by a signal.
//!
//! A primary whose replicas lack some of its writes holds writes back first, and
//! stops once they have them or `shutdown-timeout` has passed: whoever takes
//! over then has all that was answered.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use super::{ClientId, Store};
use crate::db::{Bytes, now_ms};
use crate::position::Offset;
use crate::resp::Reply;

/// What `SHUTDOWN` was told.
#[derive(Debug, Clone, Copy, Default)]
struct Options {
    save: bool,
    now: bool,
    force: bool,
}

/// A stop that waits for replicas.
pub(super) struct Leaving {
    options: Options,
    /// How far they are to get.
    target: Offset,
    /// When to stop waiting.
    deadline: Instant,
    /// Who asked, unless it was a signal. It runs nothing more meanwhile.
    asker: Option<ClientId>,
}

fn error(message: impl Into<String>) -> Reply {
    Reply::Error(message.into())
}

impl Store {
    /// `SHUTDOWN [NOSAVE|SAVE] [NOW] [FORCE] | ABORT` of `asker`. `None` if
    /// there is no reply: the server is to stop, or will once replicas have
    /// caught up.
    pub(super) fn shutdown(&mut self, asker: Option<ClientId>, args: &[Bytes]) -> Option<Reply> {
        let mut options = Options::default();
        let (mut no_save, mut abort) = (false, false);

        for word in &args[1..] {
            match word.to_ascii_uppercase().as_slice() {
                b"SAVE" => options.save = true,
                b"NOSAVE" => no_save = true,
                b"NOW" => options.now = true,
                b"FORCE" => options.force = true,
                b"ABORT" => abort = true,
                _ => return Some(error("ERR syntax error")),
            }
        }

        if (options.save && no_save) || (abort && args.len() > 2) {
            return Some(error("ERR syntax error"));
        }

        if abort {
            return Some(self.abort_shutdown());
        }

        let timeout = self.config.shutdown_timeout.filter(|_| !options.now);

        if let Some(timeout) = timeout
            && !self.is_replica()
            && self.lacking(self.offset()) > 0
        {
            if self.leaving.is_some() {
                return Some(error("ERR Shutdown already in progress."));
            }

            let now = Instant::now();
            self.leaving = Some(Leaving {
                options,
                target: self.offset(),
                deadline: now.checked_add(timeout).unwrap_or(now),
                asker,
            });
            // Those with nothing new to report say nothing by themselves.
            self.ask_acks = true;
            return None;
        }

        self.stop(options).err()
    }

    /// How many replicas that follow the stream have not got to `target`. Those
    /// still being sent the data would take too long to wait for.
    fn lacking(&self, target: Offset) -> usize {
        let online = self.replicas.values().filter(|r| r.copying.is_none());
        online
            .filter(|r| r.acked.is_none_or(|at| at < target))
            .count()
    }

    fn abort_shutdown(&mut self) -> Reply {
        let Some(leaving) = self.leaving.take() else {
            return error("ERR No shutdown in progress.");
        };

        if let Some(asker) = leaving.asker {
            let reply = error("ERR Errors trying to SHUTDOWN. Check logs.");
            self.blocking.replies.push((asker, reply));
        }

        Reply::ok()
    }

    /// Makes what is logged durable and has the loop end.
    fn stop(&mut self, options: Options) -> Result<(), Reply> {
        if options.save {
            let saved = self.backups.save(&self.dbs, now_ms());

            if let Err(e) = saved
                && !options.force
            {
                return Err(error(format!("ERR {e}")));
            }
        }

        // Whoever turned the log on counts on having it.
        if self.aof.as_ref().is_some_and(|a| a.is_starting())
            && let Err(e) = self.complete_log()
            && !options.force
        {
            return Err(error(format!("ERR {e}")));
        }

        if let Some(aof) = &mut self.aof
            && let Err(e) = aof.sync()
            && !options.force
        {
            return Err(error(format!("ERR {e}")));
        }

        self.stopping = true;
        Ok(())
    }

    /// Stops if the replicas that are waited for have caught up, or the time for
    /// that is over.
    pub(super) fn tend_shutdown(&mut self) {
        let Some(leaving) = &self.leaving else {
            return;
        };

        let lacking = self.lacking(leaving.target);

        if lacking > 0 && Instant::now() < leaving.deadline {
            return;
        }

        if lacking > 0 {
            eprintln!("mq-kv: stopping with {lacking} replicas that lack writes");
        }

        let (options, asker) = (leaving.options, leaving.asker);
        let stopped = self.stop(options);
        self.leaving = None;

        if let Err(reply) = stopped {
            if let Reply::Error(e) = &reply {
                eprintln!("mq-kv: could not stop: {e}");
            }

            if let Some(asker) = asker {
                self.blocking.replies.push((asker, reply));
            }
        }
    }

    /// Whether writes wait for the server to stop.
    pub(super) fn is_leaving(&self) -> bool {
        self.leaving.is_some()
    }

    /// Whether this client asked for a stop that is being waited for.
    pub(super) fn asked_to_leave(&self, id: ClientId) -> bool {
        self.leaving.as_ref().is_some_and(|l| l.asker == Some(id))
    }

    /// When the wait for replicas ends.
    pub(super) fn leaving_deadline(&self) -> Option<Instant> {
        self.leaving.as_ref().map(|l| l.deadline)
    }

    /// Stops as `SHUTDOWN` would once `asked` is set. If that fails, the server
    /// goes on and `asked` is cleared, so that it can be asked again.
    pub fn stop_when(&mut self, asked: Arc<AtomicBool>) {
        self.stop_asked = Some(asked);
    }

    pub(in crate::server) fn stop_if_asked(&mut self) {
        let Some(asked) = &self.stop_asked else {
            return;
        };

        if !asked.swap(false, Ordering::Relaxed) {
            return;
        }

        match self.shutdown(None, &[b"SHUTDOWN".to_vec()]) {
            None => eprintln!("mq-kv: stopping, as asked"),
            Some(Reply::Error(e)) => eprintln!("mq-kv: could not stop: {e}"),
            Some(_) => {}
        }
    }
}
