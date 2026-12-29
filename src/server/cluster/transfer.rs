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

mod export;
mod import;
mod wire;

use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use self::export::Export;
use self::import::Import;
use super::{Cluster, error};
use crate::cluster::{NodeId, Slots, View};
use crate::resp::Reply;
use crate::server::ClientId;
use crate::slot::Slot;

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
        let until = self.export.as_ref()?.held_until()?;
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

    /// The slots whose keys are arriving, if any are.
    fn incoming(&self) -> Option<Slots> {
        let mut all = Slots::default();

        for import in self.imports.values() {
            import.slots.iter().for_each(|slot| all.set(slot, true));
        }

        (!self.imports.is_empty()).then_some(all)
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

/// `0-5 9-9`
fn ranges(slots: &Slots) -> String {
    let mut ranges: Vec<(u16, u16)> = Vec::new();

    for slot in slots.iter().map(Slot::get) {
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
    slots.iter().all(|slot| served.has(slot))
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
            slots.iter().for_each(|slot| named.set(slot, true));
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

            for slot in slots.iter() {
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

        if transfers.export.as_ref().is_some_and(Export::is_told) {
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
        let export = self
            .transfers
            .export
            .iter()
            .map(|e| line(Direction::Export, &e.slots, e.target, e.state(), ""));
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
