//! `SAVE`, `BGSAVE` and `BGREWRITEAOF`.

use std::io;

use super::{Store, error};
use crate::backup::SaveMode;
use crate::db::now_ms;
use crate::resp::Reply;

impl Store {
    /// `SAVE` and `BGSAVE`
    pub(super) fn save(&mut self, mode: SaveMode) -> Reply {
        match self.backups.start(&self.db, now_ms(), mode) {
            Ok(()) if mode == SaveMode::Blocking => Reply::ok(),
            Ok(()) => Reply::Simple("Background saving started"),
            Err(e) => error(format!("ERR {e}")),
        }
    }

    /// `BGREWRITEAOF`
    pub(super) fn rewrite(&mut self) -> io::Result<Reply> {
        Ok(match &mut self.aof {
            None => error("ERR AOF is not enabled"),
            Some(aof) if aof.is_rewriting() => {
                error("ERR Background append only file rewriting already in progress")
            }
            Some(aof) => {
                aof.start_rewrite(&self.db, now_ms())?;
                Reply::Simple("Background append only file rewriting started")
            }
        })
    }
}
