//! `WAIT` and `WAITAOF`: waiting until writes have reached replicas and disks.
//!
//! Replication is asynchronous: a write is answered before any replica has it.
//! To tell how far each replica is, the primary counts the bytes it has sent
//! (the replication offset), and replicas answer with the bytes they have
//! applied (`REPLCONF ACK`) and fsynced (`FACK`). A client remembers the offset
//! after its last write, and waits until enough replicas have passed it.

use crate::position::{LogPos, Offset};
use std::time::{Duration, Instant};

use super::backlog::is_quiet;
use super::session::Blocked;
use super::{ClientId, Store};
use crate::command::table::{self, Command, ServerCmd};
use crate::command::{Logged, parse_int};
use crate::db::{Bytes, now_ms};
use crate::resp::Reply;

/// Where the numbering of a new primary's stream begins: later than that of any
/// primary before it, so that a replica left with an old one never looks ahead.
/// It moves on by about a million a millisecond, more than is ever written.
pub(super) fn first_offset() -> Offset {
    Offset::new(now_ms() << 20)
}

/// What a client waits for.
#[derive(Debug, Clone, Copy)]
pub(super) struct Wait {
    /// Replicas that must have the writes.
    replicas: usize,
    /// For `WAITAOF`: whether they, and this server, must have fsynced them.
    aof: Option<bool>,
}

/// How far a client's writes go, on the wire and in the AOF.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) struct Written {
    offset: Offset,
    aof: LogPos,
}

fn error(message: &str) -> Reply {
    Reply::Error(message.into())
}

fn count(arg: &[u8], most: i64) -> Result<usize, Reply> {
    let value = parse_int(arg).map_err(|e| error(e.message()))?;

    if !(0..=most).contains(&value) {
        return Err(error("ERR value is out of range"));
    }

    Ok(value as usize)
}

/// Milliseconds, where 0 means for ever.
fn timeout(arg: &[u8]) -> Result<Option<Duration>, Reply> {
    let millis =
        parse_int(arg).map_err(|_| error("ERR timeout is not an integer or out of range"))?;
    let millis = u64::try_from(millis).map_err(|_| error("ERR timeout is negative"))?;
    // Bounded, so that adding it to the clock cannot overflow.
    Ok((millis > 0).then(|| Duration::from_millis(millis.min(1 << 50))))
}

impl Store {
    /// Sends a command to every replica, moving the offset on.
    pub(super) fn propagate(&mut self, command: &Logged) {
        // Counted while there are no replicas too, or one that comes back would not
        // know that it missed something.
        if self.is_replica() || (self.replicas.is_empty() && self.backlog.is_none()) {
            return;
        }

        let mut encoded = Vec::new();
        command.encode(&mut encoded);
        self.offset += encoded.len() as u64;

        if let Some(backlog) = &mut self.backlog {
            backlog.append(&encoded, is_quiet(&command.args));
        }

        for replica in self.replicas.values_mut() {
            if replica.copying.is_none() || Self::is_for_copies(&command.args) {
                replica.stream.extend_from_slice(&encoded);
            }
        }
    }

    /// The bytes sent to replicas so far.
    pub(super) fn offset(&self) -> Offset {
        self.offset
    }

    /// Where the replication stream and the AOF end now.
    pub(super) fn position(&self) -> Written {
        Written {
            offset: self.offset,
            aof: self
                .aof
                .as_ref()
                .map_or_else(LogPos::default, |a| a.position()),
        }
    }

    /// Remembers where the client's writes end, if it made any since `before`.
    pub(super) fn note_writes(&mut self, id: ClientId, before: Written) {
        let now = self.position();

        if now != before
            && let Some(session) = self.sessions.get_mut(&id)
        {
            session.written = now;
        }
    }

    /// Reads `REPLCONF ACK offset [FACK offset]`, which gets no reply.
    pub(super) fn replica_ack(&mut self, id: ClientId, args: &[Bytes]) {
        let Some(replica) = self.replicas.get_mut(&id) else {
            return;
        };

        if replica.copying.is_some() {
            return;
        }

        // Counted by the replica from the end of its initial copy.
        let absolute = |n: &Bytes| Some(replica.start + u64::try_from(parse_int(n).ok()?).ok()?);

        replica.heard = Some(now_ms());

        match args {
            [name, ack, offset, rest @ ..]
                if name.eq_ignore_ascii_case(b"REPLCONF") && ack.eq_ignore_ascii_case(b"ACK") =>
            {
                replica.acked = absolute(offset).or(replica.acked);

                if let Some(upto) = replica.acked {
                    let newest = self.pings.newest(replica.start, upto);
                    replica.confirmed = newest.or(replica.confirmed);
                }

                if let [fack, synced] = rest
                    && fack.eq_ignore_ascii_case(b"FACK")
                {
                    replica.synced = absolute(synced).or(replica.synced);
                }
            }
            _ => {}
        }
    }

    /// Replicas that have everything up to `written`, on disk if `fsynced`.
    fn replicas_with(&self, written: Written, fsynced: bool) -> usize {
        self.replicas
            .values()
            .filter(|r| {
                let reached = if fsynced { r.synced } else { r.acked };
                reached.is_some_and(|at| at >= written.offset)
            })
            .count()
    }

    /// The reply to a wait as things stand, and whether it is what was asked.
    fn wait_state(&self, wait: Wait, written: Written) -> (Reply, bool) {
        let fsynced = wait.aof.is_some();
        let replicas = self.replicas_with(written, fsynced);
        let enough = replicas >= wait.replicas;
        let replicas = Reply::count(replicas);

        match wait.aof {
            None => (replicas, enough),
            Some(needs_local) => {
                let local = self.aof.as_ref().is_some_and(|a| a.synced() >= written.aof);
                let reply = Reply::Array(vec![Reply::Int(local.into()), replicas]);
                (reply, enough && (local || !needs_local))
            }
        }
    }

    /// `WAIT numreplicas timeout` and `WAITAOF numlocal numreplicas timeout`.
    /// `None` leaves the client waiting.
    pub(super) fn wait_command(
        &mut self,
        id: ClientId,
        command: ServerCmd,
        args: &[Bytes],
    ) -> Option<Reply> {
        self.start_wait(id, command, args).unwrap_or_else(Some)
    }

    fn start_wait(
        &mut self,
        id: ClientId,
        command: ServerCmd,
        args: &[Bytes],
    ) -> Result<Option<Reply>, Reply> {
        let (wait, limit) = match (command, args) {
            (ServerCmd::Wait, [_, replicas, limit]) => {
                if self.is_replica() {
                    return Err(error("ERR WAIT cannot be used with replica instances."));
                }

                let replicas = count(replicas, i32::MAX.into())?;
                let wait = Wait {
                    replicas,
                    aof: None,
                };
                (wait, timeout(limit)?)
            }
            (_, [_, local, replicas, limit]) => {
                let local = count(local, 1)? == 1;
                let replicas = count(replicas, i32::MAX.into())?;
                let limit = timeout(limit)?;

                if self.is_replica() {
                    return Err(error("ERR WAITAOF cannot be used with replica instances."));
                }

                if local && self.aof.is_none() {
                    return Err(error(
                        "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.",
                    ));
                }

                let wait = Wait {
                    replicas,
                    aof: Some(local),
                };
                (wait, limit)
            }
            _ => return Err(error("ERR wrong number of arguments")),
        };

        let Some(written) = self.sessions.get(&id).map(|s| s.written) else {
            return Err(error("ERR no session"));
        };
        let (reply, done) = self.wait_state(wait, written);

        // A transaction cannot stop half way.
        if done || self.in_exec {
            return Ok(Some(reply));
        }

        let name = if command == ServerCmd::Wait {
            "WAIT"
        } else {
            "WAITAOF"
        };
        let spec = table::lookup(name.as_bytes()).filter(|s| s.command == Command::Server(command));
        let Some((spec, session)) = spec.zip(self.sessions.get_mut(&id)) else {
            return Err(error("ERR no session"));
        };

        let deadline = limit.map(|t| Instant::now() + t);
        self.blocking.deadlines.extend(deadline.map(|at| (at, id)));
        session.blocked = Some(Blocked {
            spec: *spec,
            args: args.to_vec(),
            keys: Vec::new(),
            empty: Reply::NullArray,
            wait: Some(wait),
            query: None,
            deadline,
            retry: None,
        });
        self.blocking.acks.push(id);
        self.ask_acks = true;
        Ok(None)
    }

    /// Answers those whose writes have now arrived.
    pub(super) fn serve_waiting(&mut self) {
        for id in self.blocking.acks.clone() {
            let Some(session) = self.sessions.get(&id) else {
                continue;
            };
            let Some(wait) = session.blocked.as_ref().and_then(|b| b.wait) else {
                continue;
            };
            let (reply, done) = self.wait_state(wait, session.written);

            if done && self.unblock(id).is_some() {
                self.blocking.replies.push((id, reply));
            }
        }
    }

    /// The reply to a client that gave up waiting: how far things got.
    pub(super) fn timed_out(&self, id: ClientId, blocked: Blocked) -> Reply {
        match (blocked.wait, self.sessions.get(&id)) {
            (Some(wait), Some(session)) => self.wait_state(wait, session.written).0,
            _ => blocked.empty,
        }
    }

    /// Asks replicas to report now, once for all who started waiting.
    pub(super) fn request_acks(&mut self) {
        if std::mem::take(&mut self.ask_acks) {
            let ask = ["REPLCONF", "GETACK", "*"].map(|a| a.as_bytes().to_vec());
            self.propagate(&Logged::first(ask.into()));
        }
    }

    /// There is no log any more: positions in it mean nothing to a later one,
    /// and whoever waits for it to be on disk would wait for ever.
    pub(super) fn forget_logged(&mut self) {
        let mut waiting = Vec::new();

        for (&id, session) in &mut self.sessions {
            session.written.aof = LogPos::default();
            let wait = session.blocked.as_ref().and_then(|b| b.wait);

            if wait.is_some_and(|w| w.aof == Some(true)) {
                waiting.push(id);
            }
        }

        for id in waiting {
            if self.unblock(id).is_some() {
                let reply = error("ERR WAITAOF cannot wait: appendonly was turned off.");
                self.blocking.replies.push((id, reply));
            }
        }
    }

    /// A server that is no longer the primary has no replicas to wait for, and no
    /// writes that would end a `BLPOP`.
    pub(super) fn abort_waits(&mut self) {
        let sessions = self.sessions.iter();
        let blocked = sessions.filter(|(_, s)| s.blocked.is_some());
        let ids: Vec<ClientId> = blocked.map(|(&id, _)| id).collect();

        for id in ids {
            if self.unblock(id).is_some() {
                let reply = error(
                    "UNBLOCKED force unblock from blocking operation, instance state changed",
                );
                self.blocking.replies.push((id, reply));
            }
        }
    }
}
