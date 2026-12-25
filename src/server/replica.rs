//! Replication as the event loop sees it, on both sides.

use std::sync::Arc;

use mio::Waker;

use super::wait::first_offset;
use super::{ClientId, Close, Replica, Store};
use crate::aof::snapshot;
use crate::command::table::{self, Command, ConnectionCmd, PubSubCmd, TransactionCmd};
use crate::command::{self, Context, Log};
use crate::db::{Bytes, Db, now_ms};
use crate::replication::{Ack, Event, Link, SNAPSHOT_END};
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
    /// Bytes of the stream applied since the copy.
    offset: u64,
    /// The primary's offset when it took the copy.
    base: u64,
    /// The offset known to be in the AOF on disk.
    synced: u64,
    /// An offset and the AOF position that must be on disk for it.
    syncing: Option<(u64, u64)>,
    /// A batch of commands has not been acknowledged.
    unacked: bool,
}

impl Store {
    /// Whether this server copies a primary.
    pub(super) fn is_replica(&self) -> bool {
        self.upstream.is_some()
    }

    /// Starts following `host:port`.
    pub fn follow(&mut self, host: String, port: u16) {
        self.primary = Some((host, port));
        // The data stays until the new copy, so how far it got does too.
        if let Some(upstream) = self.upstream.take() {
            self.held = upstream.base + upstream.offset;
        }

        // Replicas of a replica are not supported.
        for id in self.replicas.keys() {
            if let Some(session) = self.sessions.get_mut(id) {
                session.close = Some(Close::Now);
            }
        }

        self.replicas.clear();
        self.abort_waits();
        self.abandon_unsynced();
        self.connect_primary();
    }

    /// Needs the event loop's waker, so waits for it.
    pub(super) fn connect_primary(&mut self) {
        if let (Some((host, port)), Some(waker)) = (self.primary.clone(), &self.waker) {
            if self.held == 0 {
                // What an earlier run saved.
                let saved = self.aof.as_ref().and_then(|a| a.replica_offset());
                self.held = saved.unwrap_or(0);
            }

            let link = Link::start(
                host,
                port,
                self.config.primary.clone(),
                self.terms.data,
                Arc::clone(waker),
            );
            self.upstream = Some(Upstream {
                link,
                loading: None,
                transaction: None,
                up: false,
                offset: 0,
                base: self.held,
                synced: 0,
                syncing: None,
                unacked: false,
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
            // Keeps the data and starts taking writes, numbered on from what it
            // had, whatever the clocks say.
            if self.primary.is_some() || self.is_replaced() {
                self.start_term();
            }

            if let Some(upstream) = &self.upstream {
                let had = upstream.base + upstream.offset;
                self.offset = had.max(first_offset());
            }

            if let Some(aof) = &mut self.aof
                && let Err(e) = aof.forget_replica_offset()
            {
                eprintln!("mq-kv: cannot remove the replication offset: {e}");
            }

            self.held = 0;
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
    pub(super) fn sync(&mut self, id: ClientId, args: &[Bytes]) -> Option<Reply> {
        if self.is_replica() {
            return Some(Reply::Error("ERR a replica cannot have replicas".into()));
        }

        // `SYNC [term]`: the term of the data the replica holds.
        let theirs = match args {
            [_] => 0,
            [_, term] => match std::str::from_utf8(term).ok().and_then(|t| t.parse().ok()) {
                Some(term) => term,
                None => return Some(Reply::Error("ERR invalid term".into())),
            },
            _ => return Some(Reply::Error("ERR syntax error".into())),
        };

        if let Err(refused) = self.check_term(theirs) {
            return Some(refused);
        }

        if self.is_replaced() {
            return Some(Reply::Error(
                "STALETERM this primary has been replaced".into(),
            ));
        }

        let mut stream = Vec::new();
        resp::encode_command(&[b"FLUSHALL".to_vec()], &mut stream);
        stream.extend(snapshot(&self.db, now_ms()));
        stream.extend_from_slice(SNAPSHOT_END);
        // So that replicas can tell which of them has more.
        let start = self.offset().to_string().into_bytes();
        let numbering = vec![b"REPLCONF".to_vec(), b"OFFSET".to_vec(), start];
        resp::encode_command(&numbering, &mut stream);
        let term = self.terms.data.to_string().into_bytes();
        let term = vec![b"REPLCONF".to_vec(), b"TERM".to_vec(), term];
        resp::encode_command(&term, &mut stream);
        let copy = Some(stream.len());
        let replica = Replica {
            stream,
            copy,
            start: self.offset(),
            acked: None,
            synced: None,
            heard: None,
            confirmed: None,
        };
        self.replicas.insert(id, replica);
        None
    }

    /// The replication section of `INFO`.
    pub(super) fn replication_info(&self) -> String {
        match (&self.primary, &self.upstream) {
            (Some((host, port)), upstream) => format!(
                "role:slave\r\nmaster_host:{host}\r\nmaster_port:{port}\r\n\
                 master_link_status:{}\r\nslave_repl_offset:{}\r\nmaster_repl_term:{}\r\n",
                if upstream.as_ref().is_some_and(|u| u.up) {
                    "up"
                } else {
                    "down"
                },
                upstream.as_ref().map_or(0, |u| u.base + u.offset),
                self.terms.data
            ),
            _ => format!(
                "role:master\r\nconnected_slaves:{}\r\nmaster_repl_offset:{}\r\n\
                 master_repl_term:{}\r\nmaster_replaced:{}\r\nmaster_quorum:{}\r\n",
                self.replicas.len(),
                self.offset(),
                self.terms.data,
                u8::from(self.is_replaced()),
                u8::from(!self.lacks_quorum())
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
                    upstream.unacked = true;

                    for (args, length) in commands {
                        // Not part of the stream that offsets count.
                        if let [name, what, base] = args.as_slice()
                            && name == b"REPLCONF"
                            && what == b"OFFSET"
                        {
                            if let Some(upstream) = &mut self.upstream {
                                upstream.base = std::str::from_utf8(base)
                                    .ok()
                                    .and_then(|n| n.parse().ok())
                                    .unwrap_or(0);
                            }

                            continue;
                        }

                        if let [name, what, term] = args.as_slice()
                            && name == b"REPLCONF"
                            && what == b"TERM"
                        {
                            if let Some(term) =
                                std::str::from_utf8(term).ok().and_then(|t| t.parse().ok())
                            {
                                self.adopt_term(term);
                            }

                            continue;
                        }

                        if let Some(upstream) = &mut self.upstream
                            && upstream.up
                        {
                            upstream.offset += length as u64;
                        }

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

    /// Reports to the primary, once what it sent is applied and logged.
    pub(super) fn acknowledge(&mut self) {
        let aof = self.aof.as_ref().map(|a| (a.position(), a.synced()));
        let Some(upstream) = &mut self.upstream else {
            return;
        };

        if !std::mem::take(&mut upstream.unacked) {
            return;
        }

        if let Some((position, synced)) = aof {
            let offset = upstream.offset;

            if synced >= position {
                upstream.synced = offset;
                upstream.syncing = None;
            } else {
                // Remembers one point to reach, so that a busy stream still
                // advances.
                if let Some((waiting, needed)) = upstream.syncing
                    && synced >= needed
                {
                    upstream.synced = waiting;
                    upstream.syncing = None;
                }

                upstream.syncing.get_or_insert((offset, position));
            }
        }

        let ack = upstream.up.then(|| Ack {
            offset: upstream.offset,
            synced: aof.map(|_| upstream.synced),
        });
        if upstream.up
            && let Some(aof) = &mut self.aof
            && let Err(e) = aof.save_replica_offset(upstream.base + upstream.offset)
        {
            eprintln!("mq-kv: cannot save the replication offset: {e}");
        }

        // Fails only if the link is gone, and then there is nobody to tell.
        let _ = upstream.link.acks.send(ack);
    }

    fn apply(&mut self, args: Args) {
        let Some(upstream) = &mut self.upstream else {
            return;
        };

        let command = args.first().and_then(|name| table::lookup(name));

        match command.map(|spec| spec.command) {
            Some(Command::Connection(ConnectionCmd::Ping)) => {}
            // `REPLCONF GETACK`: every batch is acknowledged anyway.
            None if args.first().is_some_and(|a| a == b"REPLCONF") => {}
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
        upstream.offset = 0;
        upstream.synced = 0;
        upstream.syncing = None;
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
