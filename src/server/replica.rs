//! Replication as the event loop sees it, on both sides.

use std::sync::Arc;

use mio::Waker;

use super::{ClientId, Close, Replica, Store};
use crate::aof::snapshot;
use crate::command::table::{self, Command, ConnectionCmd, PubSubCmd, TransactionCmd};
use crate::command::{self, Context, Log};
use crate::db::{Bytes, Db, now_ms};
use crate::replication::{Event, Link, SNAPSHOT_END};
use crate::resp::{self, Args, Reply};

/// Batches applied before clients get another turn.
const BATCHES_PER_TURN: usize = 16;

/// The primary this server copies.
pub(super) struct Upstream {
    link: Link,
    /// The initial copy while it arrives; clients still see the old data.
    loading: Option<Db>,
    /// A transaction whose `EXEC` has not arrived.
    transaction: Option<Vec<Args>>,
    pub up: bool,
}

impl Store {
    /// Whether this server copies a primary.
    pub(super) fn is_replica(&self) -> bool {
        self.upstream.is_some()
    }

    /// Starts following `host:port`.
    pub fn follow(&mut self, host: String, port: u16) {
        self.primary = Some((host, port));
        self.upstream = None;

        // Replicas of a replica are not supported.
        for id in self.replicas.keys() {
            if let Some(session) = self.sessions.get_mut(id) {
                session.close = Some(Close::Now);
            }
        }

        self.replicas.clear();
        self.connect_primary();
    }

    /// Needs the event loop's waker, so waits for it.
    pub(super) fn connect_primary(&mut self) {
        if let (Some((host, port)), Some(waker)) = (self.primary.clone(), &self.waker) {
            let link = Link::start(host, port, self.config.primary.clone(), Arc::clone(waker));
            self.upstream = Some(Upstream {
                link,
                loading: None,
                transaction: None,
                up: false,
            });
        }
    }

    /// Sets what wakes the event loop when replication data arrives.
    pub(super) fn set_waker(&mut self, waker: Waker) {
        self.waker = Some(Arc::new(waker));
        self.connect_primary();
    }

    /// `REPLICAOF`
    pub(super) fn replicaof(&mut self, args: &[Bytes]) -> Reply {
        let [_, host, port] = args else {
            return Reply::Error("ERR wrong number of arguments".into());
        };

        if host.eq_ignore_ascii_case(b"NO") && port.eq_ignore_ascii_case(b"ONE") {
            // Keeps the data and starts taking writes.
            self.primary = None;
            self.upstream = None;
            return Reply::ok();
        }

        let port = std::str::from_utf8(port).ok().and_then(|p| p.parse().ok());

        match (std::str::from_utf8(host), port) {
            (Ok(host), Some(port)) => {
                self.follow(host.to_string(), port);
                Reply::ok()
            }
            _ => Reply::Error("ERR Invalid master port".into()),
        }
    }

    /// Turns the client into a replica: the data now, then every change.
    pub(super) fn sync(&mut self, id: ClientId) -> Option<Reply> {
        if self.is_replica() {
            return Some(Reply::Error("ERR a replica cannot have replicas".into()));
        }

        let mut stream = Vec::new();
        resp::encode_command(&[b"FLUSHALL".to_vec()], &mut stream);
        stream.extend(snapshot(&self.db, now_ms()));
        stream.extend_from_slice(SNAPSHOT_END);
        let copy = Some(stream.len());
        self.replicas.insert(id, Replica { stream, copy });
        None
    }

    /// The replication section of `INFO`.
    pub(super) fn replication_info(&self) -> String {
        match (&self.primary, &self.upstream) {
            (Some((host, port)), upstream) => format!(
                "role:slave\r\nmaster_host:{host}\r\nmaster_port:{port}\r\n\
                 master_link_status:{}\r\n",
                if upstream.as_ref().is_some_and(|u| u.up) {
                    "up"
                } else {
                    "down"
                }
            ),
            _ => format!(
                "role:master\r\nconnected_slaves:{}\r\n",
                self.replicas.len()
            ),
        }
    }

    /// Applies what has arrived from the primary.
    pub(super) fn apply_upstream(&mut self) {
        for _ in 0..BATCHES_PER_TURN {
            let Some(upstream) = &mut self.upstream else {
                return;
            };

            match upstream.link.events.try_recv() {
                Ok(Event::Connected) => upstream.loading = Some(Db::new()),
                Ok(Event::Commands(commands)) => {
                    for args in commands {
                        self.apply(args);
                    }
                }
                Ok(Event::Disconnected(why)) => {
                    if upstream.up || upstream.loading.is_some() {
                        eprintln!("mq-kv: lost the primary: {why}");
                    }

                    upstream.loading = None;
                    upstream.transaction = None;
                    upstream.up = false;
                }
                Err(_) => return,
            }
        }

        // More may be waiting.
        if let Some(waker) = &self.waker {
            let _ = waker.wake();
        }
    }

    fn apply(&mut self, args: Args) {
        let Some(upstream) = &mut self.upstream else {
            return;
        };

        let command = args.first().and_then(|name| table::lookup(name));

        match command.map(|spec| spec.command) {
            Some(Command::Connection(ConnectionCmd::Ping)) => {}
            None if args.first().is_some_and(|a| a == b"SNAPSHOT-END") => self.finish_copy(),
            Some(Command::Transaction(TransactionCmd::Multi)) => {
                upstream.transaction = Some(Vec::new());
            }
            // Applied together, so that clients never see part of it.
            Some(Command::Transaction(TransactionCmd::Exec)) => {
                let commands = upstream.transaction.take().unwrap_or_default();
                self.append(&args_of(b"MULTI"));

                for command in commands {
                    self.apply_one(command);
                }

                self.append(&args);
            }
            _ => match &mut upstream.transaction {
                Some(queued) => queued.push(args),
                None => self.apply_one(args),
            },
        }
    }

    fn append(&mut self, command: &Args) {
        if let Some(aof) = &mut self.aof {
            aof.append(command);
        }
    }

    fn finish_copy(&mut self) {
        let Some(upstream) = &mut self.upstream else {
            return;
        };

        let Some(db) = upstream.loading.take() else {
            return;
        };

        upstream.up = true;
        let expired = self.db.expired;
        self.db = db;
        self.db.expired = expired;
        self.mark_all_watched();

        if let Some(aof) = &mut self.aof {
            aof.append(&args_of(b"FLUSHALL"));
            aof.append_raw(&snapshot(&self.db, 0));
        }
    }

    fn apply_one(&mut self, args: Args) {
        let publish = Command::PubSub(PubSubCmd::Publish);

        if let [name, channel, message] = args.as_slice()
            && table::lookup(name).is_some_and(|s| s.command == publish)
        {
            self.pubsub.publish(channel, message);
            return;
        }

        let Some(upstream) = &mut self.upstream else {
            return;
        };

        let loading = upstream.loading.is_some();
        let db = upstream.loading.as_mut().unwrap_or(&mut self.db);
        let mut log = Log::default();
        // No clock: the primary decides what has expired.
        let mut ctx = Context::replaying(db, &mut log);

        match command::execute(&mut ctx, &args) {
            Reply::Error(e) => eprintln!("mq-kv: the primary sent a failing command: {e}"),
            _ if !loading => {
                self.append(&args);
                self.mark_watched(&args);
            }
            _ => {}
        }
    }
}

fn args_of(name: &[u8]) -> Args {
    vec![name.to_vec()]
}
