//! Commands about the server itself rather than the data.

mod acl;
mod client;
pub mod config;
mod filter;
mod info;
mod persistence;
mod slowlog;

use std::io;

use super::{ClientId, Store};
use crate::command::table::ServerCmd;
use crate::db::{Bytes, now_ms};
use crate::resp::Reply;

fn error(message: impl Into<String>) -> Reply {
    Reply::Error(message.into())
}

fn bulk(s: impl AsRef<str>) -> Reply {
    Reply::Bulk(s.as_ref().as_bytes().to_vec())
}

fn text(arg: &[u8]) -> String {
    String::from_utf8_lossy(arg).into_owned()
}

/// The upper-cased subcommand and what follows it.
fn subcommand(args: &[Bytes]) -> (Vec<u8>, &[Bytes]) {
    let sub = args
        .get(1)
        .map(|a| a.to_ascii_uppercase())
        .unwrap_or_default();
    (sub, args.get(2..).unwrap_or_default())
}

impl Store {
    /// Runs a command about the server.
    pub(super) fn server_command(
        &mut self,
        id: ClientId,
        command: ServerCmd,
        args: &[Bytes],
    ) -> io::Result<Option<Reply>> {
        let reply = match command {
            ServerCmd::Client => self.client(id, args),
            ServerCmd::Acl => self.acl_command(id, args),
            ServerCmd::Config => self.config_command(args),
            ServerCmd::Info => {
                let sections: Vec<String> = args[1..].iter().map(|a| text(a)).collect();
                bulk(self.info(&sections))
            }
            ServerCmd::Time => {
                let now = now_ms();
                Reply::Array(vec![
                    bulk((now / 1000).to_string()),
                    bulk((now % 1000 * 1000).to_string()),
                ])
            }
            ServerCmd::Slowlog => self.slowlog(args),
            ServerCmd::Hotkeys => self.hot_keys_command(args),
            ServerCmd::Commandlog => self.commandlog(args),
            ServerCmd::Latency => self.latency(args),
            ServerCmd::Monitor => {
                self.pubsub.monitor(id);
                Reply::ok()
            }
            ServerCmd::Save => self.save(),
            // One is never put off, so `SCHEDULE` changes nothing.
            ServerCmd::Bgsave => match args.get(1) {
                Some(word) if word.eq_ignore_ascii_case(b"CANCEL") => {
                    error(if self.backups.is_running() {
                        "ERR a save that is running cannot be cancelled"
                    } else {
                        "ERR Background saving is currently not in progress or scheduled"
                    })
                }
                Some(word) if !word.eq_ignore_ascii_case(b"SCHEDULE") => error("ERR syntax error"),
                _ => self.background_save(),
            },
            ServerCmd::Lastsave => Reply::count(self.last_saved() / 1000),
            // There are none, which tools ask about.
            ServerCmd::Module if args[1].eq_ignore_ascii_case(b"LIST") => Reply::Array(Vec::new()),
            ServerCmd::Module => error("ERR modules are not supported"),
            ServerCmd::Bgrewriteaof => self.rewrite(),
            ServerCmd::Role => self.role(),
            ServerCmd::Replicaof | ServerCmd::Slaveof => self.replicaof(args),
            ServerCmd::Failover => self.failover_command(args),
            ServerCmd::Shutdown => match self.shutdown(args) {
                // The connection closes instead.
                None => return Ok(None),
                Some(refused) => refused,
            },
            ServerCmd::Sync => return Ok(self.sync(id, args)),
            ServerCmd::Vote => self.vote(args),
            ServerCmd::Leader => self.meet_leader(args),
            ServerCmd::Wait | ServerCmd::Waitaof => {
                return Ok(self.wait_command(id, command, args));
            }
        };

        Ok(Some(reply))
    }
}
