//! `SAVE`, `BGSAVE` and `BGREWRITEAOF`.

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
