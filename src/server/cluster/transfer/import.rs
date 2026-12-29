//! The side that takes slots.

use super::{Direction, serves_all};
use crate::cluster::{NodeId, Slots};
use crate::command::table;
use crate::db::DbIndex;
use crate::resp::Reply;
use crate::server::cluster::error;
use crate::server::copy::empties;
use crate::server::{ClientId, Store};

pub(super) struct Import {
    pub(super) source: NodeId,
    pub(super) slots: Slots,
    /// Why what has come is not all there is.
    pub(super) spoilt: Option<&'static str>,
}

impl Store {
    /// `CLUSTER SYNCSLOTS BEGIN source ranges...`: the connection `id` is about
    /// to send the keys of `slots`.
    pub(in crate::server::cluster) fn begin_import(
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

        let busy = slots.iter().any(|slot| {
            view.moving.contains_key(&slot) || transfers.imports.values().any(|i| i.slots.has(slot))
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
            self.dbs[DbIndex::FIRST].incoming = cluster.transfers.incoming();
        }

        Ok(Reply::ok())
    }

    /// `CLUSTER SYNCSLOTS TAKE`: all has come, and the slots are this server's.
    pub(in crate::server::cluster) fn take_slots(&mut self, id: ClientId) -> Result<Reply, Reply> {
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let Some(import) = cluster.transfers.imports.get(&id) else {
            return Err(error("ERR No slots are being sent here"));
        };

        if let Some(why) = import.spoilt {
            return Err(error(format!("ERR {why}")));
        }

        if cluster.view.me.is_replica() || !serves_all(&cluster.view, import.source, &import.slots)
        {
            return Err(error("ERR Those slots are not the sender's to give"));
        }

        let Some(import) = cluster.transfers.imports.remove(&id) else {
            return Err(error("ERR No slots are being sent here"));
        };
        cluster.view.take_new_epoch();
        self.dbs[DbIndex::FIRST].incoming = cluster.transfers.incoming();
        let me = cluster.view.me.id;

        for slot in import.slots.iter() {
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

        let replica = cluster.view.me.is_replica();
        self.dbs[DbIndex::FIRST].incoming = cluster.transfers.incoming();

        // A replica holds what its primary does.
        if !replica {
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
