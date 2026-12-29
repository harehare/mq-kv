//! `CLUSTER MIGRATESLOTS`: slots handed over in one step.
//!
//! The server that gives them up connects to the one that takes them and sends
//! their keys a little at a time, as a copy for a replica is made, with what
//! changes meanwhile. Once the other has all but the last of it, writes are held
//! back, the rest is sent and the other is told to take the slots. Clients see
//! them at one server or the other, never split between the two.
//!
//! The one taking them runs what it is sent as commands of a client that may use
//! those slots. They reach its AOF and replicas like any others, and are removed
//! again if the connection ends before the slots are its own.

use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel, sync_channel};
use std::time::{Duration, Instant};

use mio::Waker;

use super::{Cluster, error};
use crate::address::Address;
use crate::cluster::{NodeId, Slots, View};
use crate::command::{Logged, table};
use crate::db::{Bytes, DbIndex};
use crate::replication::{self, Credentials};
use crate::resp::{self, Reply};
use crate::server::copy::{Copying, empties};
use crate::server::{ClientId, Store};
use crate::slot::{SLOTS, Slot};

/// The longest that writes are held back while the last is sent.
const HOLD: Duration = Duration::from_secs(10);
/// What may wait to be sent once writes are held back for it.
const NEARLY: usize = 256 * 1024;
/// More than this waiting means that writes come faster than they can be sent.
const BEHIND: usize = 64 * 1024 * 1024;
/// How many finished ones `GETSLOTMIGRATIONS` still tells of.
const REMEMBERED: usize = 16;

/// The slots coming and going.
#[derive(Default)]
pub(in crate::server) struct Transfers {
    /// Those being given up now.
    export: Option<Export>,
    /// Asked for, to be given up after those.
    waiting: VecDeque<(NodeId, Slots)>,
    /// Those being taken, by the connection that sends them.
    imports: HashMap<ClientId, Import>,
    finished: VecDeque<Record>,
}

struct Export {
    target: NodeId,
    slots: Slots,
    copying: Copying,
    /// What is to be sent next.
    pending: Vec<u8>,
    /// All keys are in `pending` or sent.
    copied: bool,
    chunks: SyncSender<Vec<u8>>,
    /// What came of each chunk.
    reports: Receiver<Result<(), Trouble>>,
    /// A chunk is on its way.
    sending: bool,
    /// Writes are held back until this.
    held_until: Option<Instant>,
    /// The other has been told to take the slots.
    told: bool,
}

struct Import {
    source: NodeId,
    slots: Slots,
    /// Why what has come is not all there is.
    spoilt: Option<&'static str>,
}

/// Why a chunk was not taken.
enum Trouble {
    /// The other said so, and has not done what it was asked.
    Refused(String),
    /// Nothing tells what it has done.
    Lost(io::Error),
}

impl From<io::Error> for Trouble {
    fn from(e: io::Error) -> Self {
        Self::Lost(e)
    }
}

#[derive(Clone, Copy)]
enum Direction {
    Export,
    Import,
}

/// One that has ended.
struct Record {
    direction: Direction,
    slots: Slots,
    other: NodeId,
    /// Why it was given up, if it was.
    failure: Option<String>,
}

impl Transfers {
    fn remember(&mut self, direction: Direction, slots: Slots, other: NodeId, why: Option<String>) {
        if self.finished.len() == REMEMBERED {
            self.finished.pop_front();
        }

        self.finished.push_back(Record {
            direction,
            slots,
            other,
            failure: why,
        });
    }

    /// Whether writes are held back for slots about to be given up.
    pub(in crate::server) fn held_until(&self) -> Option<Instant> {
        let until = self.export.as_ref()?.held_until?;
        (until > Instant::now()).then_some(until)
    }

    pub(in crate::server) fn is_exporting(&self) -> bool {
        self.export.is_some()
    }

    pub(in crate::server) fn is_importing(&self) -> bool {
        !self.imports.is_empty()
    }

    /// Whether the connection `id` is sending slots here, `slot` among them.
    pub(in crate::server) fn sends(&self, id: ClientId, slot: Slot) -> bool {
        self.imports.get(&id).is_some_and(|i| i.slots.has(slot))
    }

    pub(in crate::server) fn is_sender(&self, id: ClientId) -> bool {
        self.imports.contains_key(&id)
    }

    /// What has come of `key`'s slot, if it is being taken, is not all of it.
    pub(in crate::server) fn spoil(&mut self, key: Option<&[u8]>, why: &'static str) {
        let slot = key.map(Slot::of);

        for import in self.imports.values_mut() {
            if slot.is_none_or(|slot| import.slots.has(slot)) {
                import.spoilt = Some(why);
            }
        }
    }
}

fn all(slots: &Slots) -> impl Iterator<Item = Slot> {
    (0..SLOTS)
        .map(|n| Slot::wrapping(n as u64))
        .filter(|&slot| slots.has(slot))
}

/// `0-5 9-9`
fn ranges(slots: &Slots) -> String {
    let mut ranges: Vec<(u16, u16)> = Vec::new();

    for slot in all(slots).map(Slot::get) {
        match ranges.last_mut() {
            Some((_, last)) if *last + 1 == slot => *last = slot,
            _ => ranges.push((slot, slot)),
        }
    }

    let text = |(first, last): &(u16, u16)| format!("{first}-{last}");
    ranges.iter().map(text).collect::<Vec<_>>().join(" ")
}

fn serves_all(view: &View, id: NodeId, slots: &Slots) -> bool {
    let served = view.served(id);
    all(slots).all(|slot| served.has(slot))
}

/// Sends each chunk of commands and waits for all of their replies, which are
/// told of as one.
fn send(
    address: Address,
    credentials: Credentials,
    chunks: Receiver<Vec<u8>>,
    reports: Sender<Result<(), Trouble>>,
    waker: Option<Arc<Waker>>,
) {
    // It has much to take in at a time, and may be slow to make it durable.
    let mut stream = replication::open_patiently(&address, &credentials, HOLD);

    for chunk in chunks {
        let result = match &mut stream {
            Ok(stream) => exchange(stream, &chunk),
            Err(e) => Err(Trouble::Refused(format!("cannot connect: {e}"))),
        };
        let failed = result.is_err();

        if reports.send(result).is_err() {
            break;
        }

        if let Some(waker) = &waker {
            // It also looks every so often.
            let _ = waker.wake();
        }

        if failed {
            break;
        }
    }
}

fn exchange(stream: &mut (impl Read + Write), chunk: &[u8]) -> Result<(), Trouble> {
    let mut rest = chunk;
    let mut expected = 0;

    while let Some((_, used)) = resp::parse(rest).map_err(|e| io::Error::other(e.0))? {
        rest = &rest[used..];
        expected += 1;
    }

    stream.write_all(chunk)?;
    stream.flush()?;
    let (mut input, mut read) = (Vec::new(), [0; 16 * 1024]);

    while expected > 0 {
        let n = stream.read(&mut read)?;

        if n == 0 {
            return Err(io::Error::other("closed the connection").into());
        }

        input.extend_from_slice(&read[..n]);
        let mut done = 0;

        while expected > 0 {
            let refused = |e: io::Error| Trouble::Refused(e.to_string());
            let Some(used) = skip_reply(&input[done..]).map_err(refused)? else {
                break;
            };

            done += used;
            expected -= 1;
        }

        input.drain(..done);
    }

    Ok(())
}

/// How long the reply at the start of `input` is, if all of it is there. An
/// error, also inside an array, is one.
fn skip_reply(input: &[u8]) -> io::Result<Option<usize>> {
    let Some(end) = input.windows(2).position(|w| w == b"\r\n") else {
        return Ok(None);
    };
    let Some((&kind, line)) = input[..end].split_first() else {
        return Err(io::Error::other("not a reply"));
    };
    let mut used = end + 2;
    let count = || {
        let text = std::str::from_utf8(line).ok();
        let count = text.and_then(|t| t.parse::<i64>().ok());
        count.ok_or_else(|| io::Error::other("not a reply"))
    };

    match kind {
        b'-' => return Err(io::Error::other(String::from_utf8_lossy(line))),
        b'$' => {
            if let Ok(length) = usize::try_from(count()?) {
                used += length + 2;
            }
        }
        b'*' => {
            for _ in 0..count()?.max(0) {
                match skip_reply(&input[used.min(input.len())..])? {
                    Some(n) => used += n,
                    None => return Ok(None),
                }
            }
        }
        _ => {}
    }

    Ok((used <= input.len()).then_some(used))
}

fn command(words: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    let args: Vec<Bytes> = words.iter().map(|w| w.to_vec()).collect();
    resp::encode_command(&args, &mut out);
    out
}

impl Cluster {
    /// `CLUSTER MIGRATESLOTS`: takes note of what is to go where.
    pub(super) fn migrate_slots(&mut self, groups: Vec<(NodeId, Slots)>) -> Result<Reply, Reply> {
        let view = &self.view;

        if view.me.is_replica() {
            return Err(error("ERR Only a primary can give up slots"));
        }

        let mut named = Slots::default();
        let queued = self.transfers.waiting.iter().map(|(_, slots)| slots);
        let going = self.transfers.export.iter().map(|e| &e.slots);

        for slots in queued.chain(going) {
            all(slots).for_each(|slot| named.set(slot, true));
        }

        for (target, slots) in &groups {
            match view.others.get(target) {
                None => return Err(error(format!("ERR Unknown node {target}"))),
                Some(m) if m.is_replica() || m.address().is_none() => {
                    return Err(error("ERR Target node is not a master"));
                }
                Some(_) => {}
            }

            let served = view.served(view.me.id);

            for slot in all(slots) {
                let why = if !served.has(slot) {
                    "is not served by this node"
                } else if view.moving.contains_key(&slot) {
                    "is being moved by hand"
                } else if named.has(slot) {
                    "is already on its way"
                } else {
                    named.set(slot, true);
                    continue;
                };
                return Err(error(format!("ERR Slot {} {why}", slot.get())));
            }
        }

        self.transfers.waiting.extend(groups);
        Ok(Reply::ok())
    }

    /// `CLUSTER CANCELSLOTMIGRATIONS`
    pub(super) fn cancel_migrations(&mut self) -> Result<Reply, Reply> {
        let transfers = &mut self.transfers;

        if transfers.export.as_ref().is_some_and(|e| e.told) {
            return Err(error(
                "ERR The slots are being taken over and cannot be kept back",
            ));
        }

        let why = || Some("cancelled".to_string());

        for (target, slots) in std::mem::take(&mut transfers.waiting) {
            transfers.remember(Direction::Export, slots, target, why());
        }

        // Its connection ends with it, and the other drops what it has.
        if let Some(export) = transfers.export.take() {
            transfers.remember(Direction::Export, export.slots, export.target, why());
        }

        Ok(Reply::ok())
    }

    /// `CLUSTER GETSLOTMIGRATIONS`
    pub(super) fn migrations(&self) -> Reply {
        let me = self.view.me.id;
        let line = |direction, slots: &Slots, other: NodeId, state: &str, message: &str| {
            let (operation, source, target) = match direction {
                Direction::Export => ("EXPORT", me, other),
                Direction::Import => ("IMPORT", other, me),
            };
            let fields = [
                ("operation", operation.to_string()),
                ("slot_ranges", ranges(slots)),
                ("source_node", source.to_string()),
                ("target_node", target.to_string()),
                ("state", state.to_string()),
                ("message", message.to_string()),
            ];
            let words = fields.into_iter().flat_map(|(name, value)| {
                [name.as_bytes().to_vec(), value.into_bytes()].map(Reply::Bulk)
            });
            Reply::Array(words.collect())
        };
        let ended = self.transfers.finished.iter().map(|r| match &r.failure {
            None => line(r.direction, &r.slots, r.other, "success", ""),
            Some(why) => line(r.direction, &r.slots, r.other, "failed", why),
        });
        let export = self.transfers.export.iter().map(|e| {
            let state = match (e.copied, e.held_until) {
                (false, _) => "snapshotting",
                (true, None) => "streaming",
                (true, Some(_)) => "handing-over",
            };
            line(Direction::Export, &e.slots, e.target, state, "")
        });
        let waiting = self
            .transfers
            .waiting
            .iter()
            .map(|(target, slots)| line(Direction::Export, slots, *target, "waiting", ""));
        let imports = self
            .transfers
            .imports
            .values()
            .map(|i| line(Direction::Import, &i.slots, i.source, "receiving", ""));
        Reply::Array(ended.chain(export).chain(waiting).chain(imports).collect())
    }
}

impl Store {
    /// Passes what `commands`, just run, changed to the server that is being
    /// given slots.
    pub(in crate::server) fn follow_export(&mut self, commands: &[Logged]) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let Some(export) = &mut cluster.transfers.export else {
            return;
        };
        let emptied = commands
            .iter()
            .any(|c| table::lookup(&c.args[0]).is_some_and(|s| empties(s.command)));

        if emptied {
            self.fail_export("the database was emptied meanwhile".into());
            return;
        }

        export
            .copying
            .follow(&self.dbs, commands, &mut export.pending);
    }

    /// Takes the slots given up one step further.
    pub(in crate::server) fn tend_transfers(&mut self) {
        loop {
            let Some(cluster) = &mut self.cluster else {
                return;
            };

            if cluster.transfers.export.is_none() {
                if cluster.transfers.waiting.is_empty() {
                    return;
                }

                self.begin_export();
                continue;
            }

            // What is logged is part of what has to be sent.
            self.drain_log();
            let Some(cluster) = &mut self.cluster else {
                return;
            };
            let view = &cluster.view;
            let Some(export) = &mut cluster.transfers.export else {
                return;
            };
            let mut failure = None;

            while let Ok(report) = export.reports.try_recv() {
                export.sending = false;

                match report {
                    Ok(()) => {}
                    Err(Trouble::Refused(why)) => {
                        // Also of `TAKE`: there is nothing to wait for.
                        export.told = false;
                        failure = Some(why);
                    }
                    Err(Trouble::Lost(e)) => failure = Some(e.to_string()),
                }
            }

            // It may also be heard from the others that it has them.
            let answered = export.told && !export.sending && failure.is_none();

            if export.told && (answered || serves_all(view, export.target, &export.slots)) {
                self.finish_export();
                continue;
            }

            let timed_out = export.held_until.is_some_and(|at| Instant::now() >= at);
            let kept = !view.me.is_replica() && serves_all(view, view.me.id, &export.slots);

            // Told to take them, the other may have done so: only hearing from it,
            // or a long silence, tells.
            if export.told {
                if timed_out {
                    self.fail_export("no answer about taking the slots".into());
                    continue;
                }

                return;
            }

            if let Some(why) = failure {
                self.fail_export(why);
                continue;
            }

            if !kept {
                self.fail_export("this server no longer serves the slots".into());
                continue;
            }

            if timed_out {
                self.fail_export("the last writes took too long to send".into());
                continue;
            }

            if export.pending.len() > BEHIND {
                self.fail_export("writes come faster than they can be sent".into());
                continue;
            }

            if export.sending {
                return;
            }

            if !export.copied {
                export.copied = !export.copying.advance(&self.dbs, &mut export.pending);
            }

            if export.copied && export.held_until.is_none() && export.pending.len() <= NEARLY {
                export.held_until = Some(Instant::now() + HOLD);
            }

            let (chunk, take) = if !export.pending.is_empty() {
                (std::mem::take(&mut export.pending), false)
            } else if export.copied && export.held_until.is_some() {
                (command(&[b"CLUSTER", b"SYNCSLOTS", b"TAKE"]), true)
            } else {
                // Nothing of this part was in the slots.
                continue;
            };

            if export.chunks.try_send(chunk).is_err() {
                self.fail_export("the connection was lost".into());
                continue;
            }

            export.sending = true;
            export.told = take;
            return;
        }
    }

    fn begin_export(&mut self) {
        // What is logged already must not be taken for a change made meanwhile.
        self.drain_log();
        let credentials = self.config.primary.clone();
        let waker = self.waker.clone();
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let Some((target, slots)) = cluster.transfers.waiting.pop_front() else {
            return;
        };
        let address = cluster.view.others.get(&target).and_then(|m| m.address());
        let Some(address) = address else {
            let why = Some("the target is no longer known".into());
            cluster
                .transfers
                .remember(Direction::Export, slots, target, why);
            return;
        };
        let me = cluster.view.me.id.to_string();
        let mut words: Vec<Bytes> = ["CLUSTER", "SYNCSLOTS", "BEGIN", &me]
            .map(|w| w.as_bytes().to_vec())
            .to_vec();

        for range in ranges(&slots).split(' ') {
            words.extend(range.split('-').map(|n| n.as_bytes().to_vec()));
        }

        let mut pending = Vec::new();
        resp::encode_command(&words, &mut pending);
        let (chunks, to_send) = sync_channel(1);
        let (report, reports) = channel();
        std::thread::spawn(move || send(address, credentials, to_send, report, waker));
        // Alone, so that it is answered before anything is sent for the slots.
        let sending = chunks.try_send(pending).is_ok();
        cluster.transfers.export = Some(Export {
            target,
            copying: Copying::of(slots.clone()),
            slots,
            pending: Vec::new(),
            copied: false,
            chunks,
            reports,
            sending,
            held_until: None,
            told: false,
        });
    }

    fn fail_export(&mut self, why: String) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };

        if let Some(export) = cluster.transfers.export.take() {
            eprintln!(
                "mq-kv: did not hand over slots {} to {}: {why}",
                ranges(&export.slots),
                export.target
            );
            let (slots, target) = (export.slots, export.target);
            cluster
                .transfers
                .remember(Direction::Export, slots, target, Some(why));
        }
    }

    /// The other has the slots: they are its own here too, and their keys go.
    fn finish_export(&mut self) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let Some(Export { target, slots, .. }) = cluster.transfers.export.take() else {
            return;
        };

        for slot in all(&slots) {
            cluster.view.assign(slot, target);
        }

        cluster.changed();
        cluster.told_at = None;
        cluster
            .transfers
            .remember(Direction::Export, slots.clone(), target, None);
        self.save_cluster();
        self.drop_slots(&slots);
        self.redirect_blocked();
    }

    /// Removes what is kept of `slots`, which are not this server's.
    fn drop_slots(&mut self, slots: &Slots) {
        let db = DbIndex::FIRST;

        for slot in all(slots) {
            let keys: Vec<Bytes> = self.dbs[db]
                .dict
                .slot(slot)
                .map(|(key, _)| key.to_vec())
                .collect();

            for key in keys {
                self.dbs[db].remove(&key);
                self.record_deletion(db, &key);
                self.drain_log();
            }
        }
    }

    /// `CLUSTER SYNCSLOTS BEGIN source ranges...`: the connection `id` is about
    /// to send the keys of `slots`.
    pub(super) fn begin_import(
        &mut self,
        id: ClientId,
        source: NodeId,
        slots: Slots,
    ) -> Result<Reply, Reply> {
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let view = &cluster.view;
        let transfers = &cluster.transfers;

        if view.me.is_replica() {
            return Err(error("ERR Only a primary can take slots"));
        }

        if transfers.imports.contains_key(&id) || !serves_all(view, source, &slots) {
            return Err(error("ERR Those slots are not the sender's to give"));
        }

        let busy = all(&slots).any(|slot| {
            view.moving.contains_key(&slot)
                || transfers.imports.values().any(|i| i.slots.has(slot))
        });

        if busy {
            return Err(error("ERR A slot is already on its way here"));
        }

        // Left from one that did not finish.
        self.drop_slots(&slots);

        if let Some(cluster) = &mut self.cluster {
            let import = Import {
                source,
                slots,
                spoilt: None,
            };
            cluster.transfers.imports.insert(id, import);
        }

        Ok(Reply::ok())
    }

    /// `CLUSTER SYNCSLOTS TAKE`: all has come, and the slots are this server's.
    pub(super) fn take_slots(&mut self, id: ClientId) -> Result<Reply, Reply> {
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let Some(import) = cluster.transfers.imports.get(&id) else {
            return Err(error("ERR No slots are being sent here"));
        };

        if let Some(why) = import.spoilt {
            return Err(error(format!("ERR {why}")));
        }

        if cluster.view.me.is_replica() || !serves_all(&cluster.view, import.source, &import.slots) {
            return Err(error("ERR Those slots are not the sender's to give"));
        }

        let Some(import) = cluster.transfers.imports.remove(&id) else {
            return Err(error("ERR No slots are being sent here"));
        };
        cluster.view.take_new_epoch();
        let me = cluster.view.me.id;

        for slot in all(&import.slots) {
            cluster.view.assign(slot, me);
        }

        cluster.changed();
        cluster.told_at = None;
        let (slots, source) = (import.slots, import.source);
        cluster
            .transfers
            .remember(Direction::Import, slots, source, None);
        cluster.assess();
        self.save_cluster();
        Ok(Reply::ok())
    }

    /// Drops what the connection `id` sent of slots it did not hand over.
    pub(in crate::server) fn abandon_import(&mut self, id: ClientId) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let Some(import) = cluster.transfers.imports.remove(&id) else {
            return;
        };
        let why = Some("the sender went away".to_string());
        let slots = import.slots.clone();
        cluster
            .transfers
            .remember(Direction::Import, slots, import.source, why);

        // A replica holds what its primary does.
        if !cluster.view.me.is_replica() {
            self.drop_slots(&import.slots);
        }
    }

    /// An emptied database holds none of what had come.
    pub(in crate::server) fn spoil_imports_on_flush(&mut self, spec: &table::Spec) {
        if empties(spec.command)
            && let Some(cluster) = &mut self.cluster
        {
            cluster
                .transfers
                .spoil(None, "The database was emptied meanwhile");
        }
    }
}
