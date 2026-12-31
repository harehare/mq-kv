//! Replication as the event loop sees it, on both sides.

use crate::address::Address;
use crate::position::{HistoryId, LogPos, Offset, Term};
use std::sync::Arc;
use std::time::Duration;

use mio::Waker;

use super::backlog::{Backlog, is_quiet, new_id};
use super::copy::Copying;
use super::{ClientId, Replica, Store, millis};
use crate::aof::snapshot;
use crate::command::table::{self, Command, ConnectionCmd, PubSubCmd, TransactionCmd};
use crate::command::{self, Log, Logged};
use crate::db::{Bytes, Databases, DbIndex, now_ms};
use crate::replication::{Ack, Event, Link, RETRY};
use crate::resp::{self, Args, Reply};

/// Bytes written at once that show the other side to be taking them.
const TAKEN: usize = 4096;

/// Batches applied before clients get another turn.
const BATCHES_PER_TURN: usize = 16;

/// The primary this server copies.
pub(super) struct Upstream {
    link: Link,
    /// The initial copy while it arrives; clients still see the old data.
    loading: Option<Databases>,
    /// A transaction whose `EXEC` has not arrived.
    transaction: Option<Vec<Args>>,
    pub up: bool,
    /// Commands of the stream not applied yet, encoded, and whether none of them
    /// changes data. More than one only within a transaction.
    unapplied: (Vec<u8>, bool),
    /// Bytes of the stream applied over this connection, as reported.
    count: u64,
    /// The primary's offset that the data goes up to.
    applied: Offset,
    /// The offset, history and term that the stream says come next.
    next: (Offset, HistoryId, Term),
    /// The count known to be in the AOF on disk.
    synced: u64,
    /// A count and the AOF position that must be on disk for it.
    syncing: Option<(u64, LogPos)>,
    /// A batch of commands has not been acknowledged.
    unacked: bool,
    /// The primary is Valkey or Redis, and counts the stream itself.
    foreign: bool,
}

impl Upstream {
    /// The offset the data goes up to.
    pub fn applied(&self) -> Offset {
        self.applied
    }
}

impl Store {
    /// Starts following `host:port`.
    pub fn follow(&mut self, primary: Address) {
        self.primary = Some(primary);
        // The data stays until the new copy, so how far it got does too.
        if self.upstream.is_some() || self.backlog.is_some() {
            self.held = self.data_position().1;
        }

        self.upstream = None;

        // Replicas of a replica are not supported.
        self.doomed.extend(self.replicas.keys().copied());

        self.replicas.clear();
        self.abort_waits();
        self.abandon_unsynced();
        self.connect_primary(Duration::ZERO);
    }

    /// Connects after `delay`. Needs the event loop's waker, so waits for it.
    pub(super) fn connect_primary(&mut self, delay: Duration) {
        if let (Some(primary), Some(waker)) = (self.primary.clone(), &self.waker) {
            // The newest term this server knows of, not that of its data: an older
            // primary must learn that it was replaced.
            let mut hello = vec![b"SYNC".to_vec(), self.terms.heard.to_string().into_bytes()];

            let me = self.group.as_ref().map_or("", |g| g.me());
            hello.push(me.as_bytes().to_vec());

            // Where to go on from, if that is known.
            if let Some(backlog) = &mut self.backlog {
                self.held = backlog.rewind();
                hello.push(backlog.id().to_string().into_bytes());
                hello.push(self.held.to_string().into_bytes());
            } else {
                hello.extend([Vec::new(), Vec::new()]);
            }

            let listening = self.port.map_or(String::new(), |port| port.to_string());
            hello.push(listening.into_bytes());
            hello.extend(self.take_over_word().map(<[u8]>::to_vec));

            let link = Link::start(
                primary,
                self.config.primary.clone(),
                hello,
                Arc::clone(waker),
                delay,
            );
            self.upstream = Some(Upstream {
                link,
                loading: None,
                transaction: None,
                up: false,
                unapplied: (Vec::new(), true),
                count: 0,
                applied: self.held,
                next: Default::default(),
                synced: 0,
                syncing: None,
                unacked: false,
                foreign: false,
            });
        }
    }

    /// Sets what wakes the event loop when replication data arrives.
    pub(super) fn set_waker(&mut self, waker: Waker) {
        let waker = Arc::new(waker);

        if let Some(aof) = &self.aof {
            aof.set_waker(waker.clone());
        }

        self.waker = Some(waker);

        // It may have been a replica until now, and a primary's stream must not go
        // on under the id of another's.
        if self.backlog.is_some() && self.primary.is_none() && self.group.is_none() {
            self.begin_history();
        }

        self.connect_primary(Duration::ZERO);
    }

    /// `REPLICAOF`
    pub(super) fn replicaof(&mut self, args: &[Bytes]) -> Reply {
        let [_, host, port] = args else {
            return Reply::Error("ERR wrong number of arguments".into());
        };

        if self.group.is_some() {
            return Reply::Error("ERR the group chooses its primary".into());
        }

        if self.cluster.is_some() {
            return Reply::Error("ERR REPLICAOF not allowed in cluster mode.".into());
        }

        if self.failover.is_some() {
            return Reply::Error("ERR REPLICAOF not allowed while failing over.".into());
        }

        if host.eq_ignore_ascii_case(b"NO") && port.eq_ignore_ascii_case(b"ONE") {
            // Keeps the data and starts taking writes.
            if self.primary.is_some() || self.is_replaced() {
                self.promote();
            }

            return Reply::ok();
        }

        let port = std::str::from_utf8(port).ok().and_then(|p| p.parse().ok());

        match (std::str::from_utf8(host), port) {
            (Ok(host), Some(port)) => {
                self.follow(Address::new(host, port));
                Reply::ok()
            }
            _ => Reply::Error("ERR Invalid master port".into()),
        }
    }

    /// Becomes a primary with the data there is.
    pub(super) fn promote(&mut self) {
        self.start_term();
        self.begin_history();
        self.held = Offset::default();
        self.primary = None;
        self.upstream = None;
    }

    /// The reply to one that would be a replica of a replica.
    fn refer(&self) -> Reply {
        match (&self.primary, &self.upstream) {
            // Its own primary may be as good, once it is known to be one.
            (Some(Address { host, port }), Some(upstream))
                if upstream.up && self.group.is_none() =>
            {
                Reply::Error(format!("{} {host} {port}", crate::replication::REFERRAL))
            }
            _ => Reply::Error("ERR a replica cannot have replicas".into()),
        }
    }

    /// Turns the client into a replica: the data now, then every change.
    pub(super) fn sync(&mut self, id: ClientId, args: &[Bytes]) -> Option<Reply> {
        // `SYNC [term [member [history offset [port [FAILOVER|FORCE]]]]]`: the newest
        // term the replica knows of, where its data ends and where it listens.
        let number = |at: usize| args.get(at).map(|arg| parse(arg));
        let theirs = number(1).unwrap_or(Some(0)).map(Term::new);
        let member = args.get(2).filter(|m| !m.is_empty());
        let member = member.map(|m| String::from_utf8_lossy(m).into_owned());
        let history = number(3).flatten().map(HistoryId::new);
        let place = history.zip(number(4).flatten().map(Offset::new));
        let theirs = theirs.filter(|term| term.is_in_reach_of(self.terms.heard));
        let Some(theirs) = theirs else {
            return Some(Reply::Error("ERR invalid term".into()));
        };

        if self.is_replica() {
            let Some(word) = args.get(6) else {
                return Some(self.refer());
            };
            let backlog = self.backlog.as_ref();
            let held = place
                .zip(backlog)
                .is_some_and(|((history, offset), log)| log.since(history, offset).is_some());

            if let Err(refused) = self.take_over(held, word) {
                return Some(refused);
            }
        }

        if let Some(group) = &self.group
            && !member.as_ref().is_some_and(|m| group.has(m))
        {
            return Some(Reply::Error("ERR not in the same group".into()));
        }

        if let Err(refused) = self.check_term(theirs) {
            return Some(refused);
        }

        if self.is_replaced() {
            return Some(Reply::Error(
                "STALETERM this primary has been replaced".into(),
            ));
        }

        // One server must not count as two while its old connection lingers.
        let older: Vec<ClientId> = self
            .replicas
            .iter()
            .filter(|(_, r)| member.is_some() && r.member == member)
            .map(|(&id, _)| id)
            .collect();

        for id in older {
            self.replicas.remove(&id);

            self.doomed.push(id);
        }

        if self.backlog.is_none() {
            let limit = self.config.backlog_size;
            let (term, offset) = (self.terms.data, self.offset);
            self.backlog = Some(Backlog::new(new_id(), term, offset, limit));
        }

        let missed = place
            .zip(self.backlog.as_ref())
            .and_then(|((history, offset), backlog)| backlog.since(history, offset));
        let (stream, counted, copying) = match missed {
            Some((stream, counted)) => {
                self.stats.sync_partial += 1;
                (stream, counted, None)
            }
            None => {
                self.stats.sync_full += 1;
                let mut stream = Vec::new();
                resp::encode_command(&args_of(b"FLUSHALL"), &mut stream);
                (stream, 0, Some(Copying::default()))
            }
        };
        let port = number(5).flatten().and_then(|n| u16::try_from(n).ok());
        let seen = self.sessions.get(&id).and_then(|s| Address::parse(&s.addr));
        let address = match member.as_deref().and_then(Address::parse) {
            Some(address) => Some(address),
            None => seen
                .zip(port)
                .map(|(seen, port)| Address::new(seen.host, port)),
        };
        let replica = Replica {
            address,
            stream,
            copying,
            // As the offset only jumps ahead, what it counts of older histories stays
            // below where the present one begins.
            start: self.offset.back(counted),
            acked: None,
            synced: None,
            heard: None,
            moved: now_ms(),
            confirmed: None,
            member,
        };
        self.replicas.insert(id, replica);
        None
    }

    /// Notes that `bytes` more were written to the replica `id`, if it is one.
    ///
    /// It reports only once it has a whole command, which for a long value over
    /// a slow link takes longer than it may be silent. That it takes what is
    /// sent shows as well that it is there; a `PING` or so, which the socket
    /// takes without it, does not.
    pub(super) fn replica_takes(&mut self, id: ClientId, bytes: usize) {
        if bytes >= TAKEN
            && let Some(replica) = self.replicas.get_mut(&id)
        {
            replica.moved = now_ms();
        }
    }

    /// Drops the replicas that have said nothing for `repl-timeout`. They report
    /// after all they are sent, a `PING` every second at least, so one that does
    /// not is stuck or gone. It may come back and go on from where it was.
    pub(super) fn drop_silent_replicas(&mut self, now: u64) {
        let limit = millis(self.config.repl_timeout);

        for (&id, replica) in &self.replicas {
            let last = replica.heard.unwrap_or(0).max(replica.moved);

            if replica.copying.is_none() && now.saturating_sub(last) > limit {
                eprintln!("mq-kv: dropping a replica that does not answer");
                // One that is listed already is closed once all the same.
                self.doomed.push(id);
            }
        }
    }

    /// `ROLE`: how clients tell a primary from a replica, and find the primary.
    pub(super) fn role(&self) -> Reply {
        let text = |s: &str| Reply::Bulk(s.as_bytes().to_vec());
        let number = |n: u64| Reply::Int(i64::try_from(n).unwrap_or(i64::MAX));

        if self.is_replica() || self.primary.is_some() {
            let (host, port) = match &self.primary {
                Some(primary) => (primary.host.as_str(), primary.port),
                None => ("", 0),
            };
            let state = match &self.upstream {
                None => "connect",
                Some(upstream) if upstream.up => "connected",
                Some(upstream) if upstream.loading.is_some() => "sync",
                Some(_) => "connecting",
            };
            return Reply::Array(vec![
                text("slave"),
                text(host),
                number(port.into()),
                text(state),
                number(self.data_position().1.get()),
            ]);
        }

        let replicas = self.replicas.iter().map(|(id, replica)| {
            let seen = self.sessions.get(id).map_or("", |s| s.addr.as_str());
            let Address { host, port } = match &replica.address {
                Some(address) => address.clone(),
                None => Address::new(Address::parse(seen).map_or(String::new(), |a| a.host), 0),
            };
            Reply::Array(vec![
                text(&host),
                text(&port.to_string()),
                text(&replica.acked.unwrap_or_default().to_string()),
            ])
        });
        Reply::Array(vec![
            text("master"),
            number(self.offset().get()),
            Reply::Array(replicas.collect()),
        ])
    }

    /// The replication section of `INFO`.
    pub(super) fn replication_info(&self) -> String {
        let nobody = Address::new("?", 0);
        let mut info = match (&self.primary, &self.upstream) {
            (primary, upstream) if self.is_replica() || primary.is_some() => {
                let Address { host, port } = primary.as_ref().unwrap_or(&nobody);
                format!(
                    "role:slave\r\nmaster_host:{host}\r\nmaster_port:{port}\r\n\
                 master_link_status:{}\r\nslave_repl_offset:{}\r\nmaster_repl_term:{}\r\n",
                    if upstream.as_ref().is_some_and(|u| u.up) {
                        "up"
                    } else {
                        "down"
                    },
                    self.data_position().1,
                    self.terms.data
                )
            }
            _ => format!(
                "role:master\r\nconnected_slaves:{}\r\nslaves_being_copied_to:{}\r\nmaster_repl_offset:{}\r\n\
                 master_repl_term:{}\r\nmaster_replaced:{}\r\nmaster_quorum:{}\r\n",
                self.replicas.len(),
                self.copying().len(),
                self.offset(),
                self.terms.data,
                u8::from(self.is_replaced()),
                u8::from(!self.lacks_quorum())
            ),
        };

        info += &format!("master_failover_state:{}\r\n", self.failover_state());
        let backlog = self.backlog.as_ref();

        // There is a history only once there is something to go on from.
        if let Some(backlog) = backlog {
            info += &format!("master_replid:{:040x}\r\n", backlog.id().get());
        }

        info += &format!(
            "repl_backlog_active:{}\r\nrepl_backlog_size:{}\r\nrepl_backlog_histlen:{}\r\n",
            u8::from(backlog.is_some()),
            backlog.map_or(0, |b| b.limit),
            backlog.map_or(0, |b| b.len()),
        );

        if let Some(group) = &self.group {
            info += &format!(
                "group_me:{}\r\ngroup_heard_term:{}\r\n",
                group.me(),
                self.terms.heard
            );
        }

        info
    }

    /// Applies what has arrived from the primary.
    pub(super) fn apply_upstream(&mut self) {
        for _ in 0..BATCHES_PER_TURN {
            let Some(upstream) = &mut self.upstream else {
                return;
            };

            match upstream.link.events.try_recv() {
                Ok(Event::Connected) => {
                    upstream.loading = Some(Databases::default());
                    upstream.transaction = None;
                    upstream.up = false;
                    self.finish_failover();
                }
                Ok(Event::Commands(commands)) => {
                    upstream.unacked = true;

                    if let Some(group) = &mut self.group {
                        group.heard_primary();
                    }

                    let mut commands = commands.into_iter();

                    while !commands.as_slice().is_empty() {
                        let loading = self.upstream.as_ref().and_then(|u| u.loading.as_ref());
                        let dbs = loading.unwrap_or(&self.dbs);
                        let ahead = self.prefetch_replayed(dbs, commands.as_slice());
                        commands.by_ref().take(ahead).for_each(|c| self.receive(c));
                    }
                }
                Ok(Event::Copy(dbs, offset)) => {
                    upstream.unacked = true;
                    upstream.foreign = true;
                    upstream.loading = Some(*dbs);
                    upstream.next.0 = Offset::new(offset);
                    self.finish_copy();
                }
                Ok(Event::Foreign(commands, offset)) => {
                    upstream.unacked = true;
                    commands.into_iter().for_each(|c| self.receive(c));

                    // Where the primary says it is, not what was counted here.
                    if let Some(upstream) = &mut self.upstream
                        && upstream.transaction.is_none()
                    {
                        upstream.applied = Offset::new(offset);
                    }
                }
                Ok(Event::Referred(primary)) if self.group.is_none() => {
                    eprintln!("mq-kv: the primary is now {primary}");
                    self.primary = Some(primary);
                }
                Ok(Event::Referred(_)) => {}
                Ok(Event::Disconnected { why, asked, fatal }) => {
                    if fatal {
                        self.stop_following(&why);
                        return;
                    }

                    if upstream.up || upstream.loading.is_some() {
                        eprintln!("mq-kv: lost the primary: {why}");
                    }

                    // A new link, which says where the data ends now.
                    self.held = upstream.applied();
                    self.upstream = None;
                    self.failover_failed(&why, asked);

                    if self.primary.is_some() {
                        self.connect_primary(RETRY);
                    }

                    return;
                }
                Err(_) => return,
            }
        }

        // More may be waiting.
        if let Some(waker) = &self.waker {
            let _ = waker.wake();
        }
    }

    /// Lets the link go and does not try again. The data stays, and the server
    /// is still a replica, its link down, until told otherwise.
    fn stop_following(&mut self, why: &str) {
        eprintln!("mq-kv: stopped following the primary: {why}");

        if let Some(upstream) = self.upstream.take() {
            self.held = upstream.applied();
        }
    }

    /// Applies one command of the stream, and counts it.
    fn receive(&mut self, args: Args) {
        // About the stream, not part of it.
        if let [name, what, value] = args.as_slice()
            && name == b"REPLCONF"
            && let Some(value) = parse(value)
        {
            self.apply_mark(what, value);
            return;
        }

        let Some(upstream) = &mut self.upstream else {
            return;
        };
        let counts = upstream.up;

        if counts {
            let (bytes, quiet) = &mut upstream.unapplied;
            *quiet &= is_quiet(&args);
            resp::encode_command(&args, bytes);
        }

        self.apply(args);

        if counts {
            self.count_applied();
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
            let offset = upstream.count;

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
            offset: upstream.count,
            synced: aof.map(|_| upstream.synced),
        });
        // Fails only if the link is gone, and then there is nobody to tell.
        let _ = upstream.link.acks.send(ack);
    }

    /// Takes note of a command applied, or of a transaction once it is whole.
    fn count_applied(&mut self) {
        let Some(upstream) = &mut self.upstream else {
            return;
        };

        if upstream.transaction.is_some() {
            return;
        }

        let (bytes, quiet) = &mut upstream.unapplied;
        upstream.count += bytes.len() as u64;
        upstream.applied += bytes.len() as u64;

        if let Some(backlog) = &mut self.backlog {
            backlog.append(bytes, *quiet);
        }

        bytes.clear();
        *quiet = true;
    }

    /// `REPLCONF OFFSET|HISTORY|TERM`: what the stream is from here on.
    fn apply_mark(&mut self, what: &[u8], value: u64) {
        let Some(upstream) = &mut self.upstream else {
            return;
        };

        match what {
            b"OFFSET" => upstream.next.0 = Offset::new(value),
            b"HISTORY" => upstream.next.1 = HistoryId::new(value),
            b"TERM" => {
                upstream.next.2 = Term::new(value);

                // During a copy it is taken on at the end.
                if upstream.up {
                    let (offset, history, term) = upstream.next;
                    upstream.applied = offset;

                    if let Some(backlog) = &mut self.backlog {
                        backlog.begin(history, term, offset);
                    }

                    self.adopt_term(term);
                }
            }
            _ => {}
        }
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
            // Not a copy after all, but what was missed.
            None if args.first().is_some_and(|a| a == b"CONTINUE") => {
                upstream.loading = None;
                upstream.up = true;
            }
            Some(Command::Transaction(TransactionCmd::Multi)) => {
                upstream.transaction = Some(Vec::new());
            }
            // Applied together, so that clients never see part of it.
            Some(Command::Transaction(TransactionCmd::Exec)) => {
                let commands = upstream.transaction.take().unwrap_or_default();
                self.append(&Logged::first(args_of(b"MULTI")));

                for command in commands {
                    self.apply_one(command);
                }

                self.append(&Logged::first(args));
            }
            _ => match &mut upstream.transaction {
                Some(queued) => queued.push(args),
                None => self.apply_one(args),
            },
        }
    }

    fn append(&mut self, command: &Logged) {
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
        let (offset, history, term) = upstream.next;
        upstream.applied = offset;
        upstream.count = 0;
        upstream.synced = 0;
        upstream.syncing = None;
        // How many keys have expired or were found goes on being counted.
        let counts: Vec<_> = self
            .dbs
            .iter()
            .map(|(_, db)| (db.expired, db.lookups))
            .collect();
        self.dbs = db;

        for (index, (expired, lookups)) in DbIndex::all().zip(counts) {
            self.dbs[index].expired = expired;
            self.dbs[index].lookups = lookups;
        }

        self.mark_all_watched();

        if let Some(hot) = &mut self.hot_keys {
            hot.clear();
        }

        self.tell_all_trackers();

        // As one, so that a crash halfway leaves the old data, and not a part of
        // the new under the old name.
        if let Some(aof) = &mut self.aof {
            aof.append(&Logged::first(args_of(b"MULTI")));
            aof.append(&Logged::first(args_of(b"FLUSHALL")));
            aof.append_raw(&snapshot(&self.dbs, 0));
            aof.append(&Logged::first(args_of(b"EXEC")));
        }

        let limit = self.config.backlog_size;
        self.backlog = Some(Backlog::new(history, term, offset, limit));
        self.adopt_term(term);
        // Nothing of the old data may be left in a file being written.
        self.follow_file_copies(&[Logged::first(args_of(b"FLUSHALL"))]);

        // Taking all this in may have been long.
        if let Some(group) = &mut self.group {
            group.heard_primary();
        }
    }

    fn apply_one(&mut self, args: Args) {
        let command = match Logged::parse(args) {
            Ok(command) => command,
            Err(e) if self.upstream.as_ref().is_some_and(|u| u.foreign) => {
                return self.stop_following(e);
            }
            Err(e) => {
                eprintln!("mq-kv: the primary sent a failing command: {e}");
                return;
            }
        };

        if let [name, channel, message] = command.args.as_slice() {
            match table::lookup(name).map(|s| s.command) {
                Some(Command::PubSub(PubSubCmd::Publish)) => {
                    self.pubsub.publish(channel, message);
                    return;
                }
                Some(Command::PubSub(PubSubCmd::Spublish)) => {
                    self.pubsub.publish_shard(channel, message);
                    return;
                }
                _ => {}
            }
        }

        let Some(upstream) = &mut self.upstream else {
            return;
        };

        let loading = upstream.loading.is_some();
        let dbs = upstream.loading.as_mut().unwrap_or(&mut self.dbs);
        let mut log = Log::default();

        let foreign = upstream.foreign;

        // No clock: the primary decides what has expired.
        match command::replay(dbs, &mut log, &command) {
            // Going on would leave a copy that differs without a word.
            Reply::Error(e) if foreign => {
                let name = command.args.first().map_or_else(Default::default, |name| {
                    String::from_utf8_lossy(name).into_owned()
                });
                self.stop_following(&format!("it sent {name}, which failed: {e}"));
            }
            Reply::Error(e) => eprintln!("mq-kv: the primary sent a failing command: {e}"),
            _ if !loading => {
                self.append(&command);
                self.follow_file_copies(std::slice::from_ref(&command));
                self.mark_watched(&command);
                self.tell_trackers(&command);
            }
            _ => {}
        }
    }
}

fn parse(number: &[u8]) -> Option<u64> {
    std::str::from_utf8(number).ok()?.parse().ok()
}

fn args_of(name: &[u8]) -> Args {
    vec![name.to_vec()]
}
