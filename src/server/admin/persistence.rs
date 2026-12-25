//! `SAVE`, `BGSAVE` and `BGREWRITEAOF`.

use super::{Store, error};
use crate::db::now_ms;
use crate::resp::Reply;

impl Store {
    /// `SAVE`: the only one that keeps clients waiting.
    pub(super) fn save(&mut self) -> Reply {
        match self.backups.save(&self.db, now_ms()) {
            Ok(()) => Reply::ok(),
            Err(e) => error(format!("ERR {e}")),
        }
    }

    /// `BGSAVE`
    pub(super) fn background_save(&mut self) -> Reply {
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
