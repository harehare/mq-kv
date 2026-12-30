//! Slots on their way from one server to another: `CLUSTER SETSLOT`, where
//! their keys are asked for meanwhile, and those left waiting when a slot goes.

use super::{Cluster, error};
use crate::cluster::{Move, NodeId, View};
use crate::db::DbIndex;
use crate::resp::Reply;
use crate::server::{ClientId, Store};
use crate::slot::Slot;

/// What `CLUSTER SETSLOT` makes of a slot.
pub(super) enum SlotState {
    /// Keys are about to come from the server named.
    Importing(NodeId),
    /// Keys are about to go to the server named.
    Migrating(NodeId),
    /// Nothing is moving.
    Stable,
    /// The server named serves it from now on.
    Node(NodeId),
}

/// How soon a change has to be in the node file.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Save {
    /// Before anything else is run.
    Now,
    /// Before the reply to the one who asked for it.
    BeforeReply,
    /// In a moment: this server only hears that a slot changed hands, which it
    /// would learn again from the others.
    Later,
}

impl Cluster {
    /// Where one whose key is not here is to ask: the server the slot goes to,
    /// or whoever has taken that one's place.
    fn destination(&self, id: NodeId) -> Option<String> {
        let mut member = self.view.member(id)?;

        if let Some(heir) = member.primary {
            member = self.view.member(heir)?;
        }

        Some(format!("{}:{}", member.ip, member.port))
    }
}

impl Store {
    /// Whether `key` is in the database a cluster has.
    fn is_here(&self, key: &[u8]) -> bool {
        let db = &self.dbs[DbIndex::FIRST];
        db.value(key).is_some() && !db.is_expired(key, self.clock.now_ms())
    }

    /// Where a command on `keys` of `slot`, which this server is giving away,
    /// is to go: here if all of them still are, to the other if none is.
    pub(super) fn while_migrating(
        &self,
        cluster: &Cluster,
        slot: Slot,
        destination: NodeId,
        keys: &[&[u8]],
    ) -> Result<(), Reply> {
        match keys.iter().filter(|key| !self.is_here(key)).count() {
            0 => Ok(()),
            missing if missing == keys.len() => match cluster.destination(destination) {
                Some(at) => Err(error(format!("ASK {} {at}", slot.get()))),
                None => Ok(()),
            },
            _ => Err(try_again()),
        }
    }

    /// Whether a client sent here by `ASK` can be answered: not while some of
    /// several keys are still on their way.
    pub(super) fn while_importing(&self, keys: &[&[u8]]) -> Result<(), Reply> {
        if keys.len() > 1 && keys.iter().any(|key| !self.is_here(key)) {
            return Err(try_again());
        }

        Ok(())
    }

    /// `CLUSTER SETSLOT`. Also tells what the change asks of the node file.
    pub(super) fn set_slot(&mut self, slot: Slot, state: SlotState) -> Result<Save, Reply> {
        let keys = self.dbs[DbIndex::FIRST].dict.slot_len(slot);
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let view = &mut cluster.view;

        if view.me.is_replica() {
            return Err(error("ERR Please use SETSLOT only with masters."));
        }

        let mut save = Save::BeforeReply;

        match state {
            SlotState::Stable => {
                view.moving.remove(&slot);
            }
            SlotState::Migrating(to) => {
                if !view.served(view.me.id).has(slot) {
                    let why = format!("ERR I'm not the owner of hash slot {}", slot.get());
                    return Err(error(why));
                }

                other_primary(view, to)?;
                view.moving.insert(slot, Move::To(to));
            }
            SlotState::Importing(from) => {
                if view.served(view.me.id).has(slot) {
                    let why = format!("ERR I'm already the owner of hash slot {}", slot.get());
                    return Err(error(why));
                }

                other_primary(view, from)?;
                view.moving.insert(slot, Move::From(from));
            }
            SlotState::Node(id) => {
                if id != view.me.id {
                    other_primary(view, id)?;

                    // They would be left where nobody looks for them.
                    if keys > 0 && view.served(view.me.id).has(slot) {
                        return Err(error(format!(
                            "ERR Can't assign hashslot {} to a different node while I still \
                             hold keys for this hash slot.",
                            slot.get()
                        )));
                    }
                }

                let served = view.served(view.me.id).has(slot);

                // Writes are taken for a slot from the next command on, so
                // what says that it is this server's has to be there already.
                if id == view.me.id && !served {
                    save = Save::Now;
                } else if id != view.me.id && !view.moving.contains_key(&slot) && !served {
                    save = Save::Later;
                }

                view.assign(slot, id);
                // Told at once, so that the clients are sent to the new owner.
                cluster.told_at = None;
            }
        }

        cluster.dirty = true;
        Ok(save)
    }

    /// Sends on those that wait here for a key of a slot another now serves.
    pub(super) fn redirect_blocked(&mut self) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };

        if cluster.seen_revision == cluster.view.revision {
            return;
        }

        cluster.seen_revision = cluster.view.revision;
        let view = &cluster.view;
        let gone: Vec<(ClientId, String)> = self
            .sessions
            .iter()
            .filter_map(|(&id, session)| {
                let blocked = session.blocked.as_ref().filter(|b| b.wait.is_none())?;
                let slot = Slot::of(blocked.keys.first()?);
                let owner = view.owner(slot).filter(|m| m.id != view.me.id)?;
                let moved = format!("MOVED {} {}:{}", slot.get(), owner.ip, owner.port);
                Some((id, moved))
            })
            .collect();

        for (id, moved) in gone {
            self.unblock(id);
            self.blocking.replies.push((id, error(moved)));
        }
    }
}

fn try_again() -> Reply {
    error("TRYAGAIN Multiple keys request during rehashing of slot")
}

/// Refuses a slot's way to or from `id` unless that is another primary.
fn other_primary(view: &View, id: NodeId) -> Result<(), Reply> {
    if id == view.me.id {
        return Err(error("ERR Can't move a hash slot to or from myself"));
    }

    match view.others.get(&id) {
        None => Err(error(format!("ERR I don't know about node {id}"))),
        Some(member) if member.is_replica() => Err(error("ERR Target node is not a master")),
        Some(_) => Ok(()),
    }
}
