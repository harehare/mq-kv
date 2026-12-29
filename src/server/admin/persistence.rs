//! `SAVE`, `BGSAVE` and `BGREWRITEAOF`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::{Store, error};
use crate::db::Bytes;
use crate::db::now_ms;
use crate::resp::Reply;

impl Store {
    /// When the data was last known to be saved, in ms: at the start, before any
    /// backup.
    pub(super) fn last_saved(&self) -> u64 {
        self.backups.last_saved().max(self.stats.started)
    }

    /// `SAVE`: the only one that keeps clients waiting.
    pub(super) fn save(&mut self) -> Reply {
        match self.backups.save(&self.dbs, now_ms()) {
            Ok(()) => Reply::ok(),
            Err(e) => error(format!("ERR {e}")),
        }
    }

    /// `SHUTDOWN [NOSAVE|SAVE] [NOW] [FORCE] | ABORT`. `None` once the server
    /// is to stop; what is logged is made durable first.
    pub(super) fn shutdown(&mut self, args: &[Bytes]) -> Option<Reply> {
        let (mut save, mut no_save, mut force, mut abort) = (false, false, false, false);

        for word in &args[1..] {
            match word.to_ascii_uppercase().as_slice() {
                b"SAVE" => save = true,
                b"NOSAVE" => no_save = true,
                // Nothing is waited for, so there is nothing to hurry.
                b"NOW" => {}
                b"FORCE" => force = true,
                b"ABORT" => abort = true,
                _ => return Some(error("ERR syntax error")),
            }
        }

        if (save && no_save) || (abort && args.len() > 2) {
            return Some(error("ERR syntax error"));
        }

        if abort {
            return Some(error("ERR No shutdown in progress."));
        }

        if save {
            let saved = self.backups.save(&self.dbs, now_ms());

            if let Err(e) = saved
                && !force
            {
                return Some(error(format!("ERR {e}")));
            }
        }

        // Whoever turned the log on counts on having it.
        if self.aof.as_ref().is_some_and(|a| a.is_starting())
            && let Err(e) = self.complete_log()
            && !force
        {
            return Some(error(format!("ERR {e}")));
        }

        if let Some(aof) = &mut self.aof
            && let Err(e) = aof.sync()
            && !force
        {
            return Some(error(format!("ERR {e}")));
        }

        self.stopping = true;
        None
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

        match self.shutdown(&[b"SHUTDOWN".to_vec()]) {
            None => eprintln!("mq-kv: stopping, as asked"),
            Some(Reply::Error(e)) => eprintln!("mq-kv: could not stop: {e}"),
            Some(_) => {}
        }
    }

    /// `BGSAVE [SCHEDULE | CANCEL]`
    pub(super) fn background_save(&mut self, options: &[Bytes]) -> Reply {
        match options {
            [] => {}
            // One is never put off, so this changes nothing.
            [word] if word.eq_ignore_ascii_case(b"SCHEDULE") => {}
            [word] if word.eq_ignore_ascii_case(b"CANCEL") => {
                let cancelled = self.backups.cancel();
                self.drop_failed_copies();

                return if cancelled {
                    Reply::Simple("Background saving cancelled")
                } else {
                    error("ERR Background saving is currently not in progress or scheduled")
                };
            }
            _ => return error("ERR syntax error"),
        }

        match self.begin_backup(now_ms()) {
            Ok(()) => Reply::Simple("Background saving started"),
            Err(e) => error(format!("ERR {e}")),
        }
    }

    /// `BGREWRITEAOF`
    pub(super) fn rewrite(&mut self) -> Reply {
        match &self.aof {
            None => error("ERR AOF is not enabled"),
            Some(aof) if aof.is_rewriting() => {
                error("ERR Background append only file rewriting already in progress")
            }
            Some(_) => {
                self.begin_rewrite();
                Reply::Simple("Background append only file rewriting started")
            }
        }
    }
}
