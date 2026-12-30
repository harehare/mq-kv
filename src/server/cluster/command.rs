//! The `CLUSTER` command.

use std::time::{Duration, Instant};

use super::health::Health;
use super::migration::Save;
use super::report::{cluster_info, node_line, nodes, shards, slots};
use super::request::{Request, Reset, SlotChange};
use super::{Cluster, bulk, error, int, unknown};
use crate::address::Address;
use crate::cluster::{Member, NodeId, ShardId, Slots};
use crate::command::table;
use crate::db::{Bytes, DbIndex};
use crate::position::Epoch;
use crate::resp::Reply;
use crate::server::{ClientId, Store};
use crate::slot::Slot;

/// How long `FORGET` keeps a member from being learned of again.
const BAN: Duration = Duration::from_secs(60);

/// What the commands that change the cluster do. `keys` is how many this server
/// holds.
impl Cluster {
    /// Notes a change to what this server says of itself, to be saved and told.
    pub(super) fn changed(&mut self) {
        self.view.changed();
        self.dirty = true;
    }

    fn forget(&mut self, id: NodeId) -> Result<Reply, Reply> {
        let view = &mut self.view;

        if id == view.me.id {
            return Err(error("ERR I tried hard but I can't forget myself..."));
        }

        if view.me.primary == Some(id) {
            return Err(error("ERR Can't forget my master!"));
        }

        if view.others.remove(&id).is_none() {
            return Err(error(format!("ERR Unknown node {id}")));
        }

        view.settle();
        self.banned.insert(id, Instant::now() + BAN);
        self.dirty = true;
        Ok(Reply::ok())
    }

    /// Returns whether the data goes too: a replica's is a copy of another's.
    fn reset(&mut self, reset: Reset, keys: usize) -> Result<bool, Reply> {
        let view = &mut self.view;

        if keys > 0 && !view.me.is_replica() {
            return Err(error(
                "ERR CLUSTER RESET can't be called with master nodes containing keys",
            ));
        }

        let was_replica = view.me.primary.take().is_some();
        (view.copied, view.voted) = (None, Epoch::default());

        if was_replica {
            view.me.shard = ShardId::random();
        }

        view.others.clear();
        view.moving.clear();
        view.me.slots = Slots::default();

        if reset == Reset::Hard {
            view.me.id = NodeId::random();
            view.me.shard = ShardId::random();
            (view.me.epoch, view.current_epoch) = Default::default();
        }

        self.meeting.clear();
        self.health = Health::default();
        self.changed();
        Ok(was_replica)
    }

    pub(super) fn replicate(&mut self, id: NodeId, keys: usize) -> Result<Reply, Reply> {
        let view = &mut self.view;

        if id == view.me.id {
            return Err(error("ERR Can't replicate myself"));
        }

        let Some(primary) = view.others.get(&id) else {
            return Err(error(format!("ERR Unknown node {id}")));
        };

        if primary.is_replica() {
            return Err(error("ERR I can only replicate a master, not a replica."));
        }

        // What it holds would be dropped for the other's data.
        if !view.me.is_replica() && (keys > 0 || !view.served(view.me.id).is_empty()) {
            return Err(error(
                "ERR To set a master the node must be empty and without assigned slots.",
            ));
        }

        view.me.shard = primary.shard;
        view.me.primary = Some(id);
        view.me.slots = Slots::default();
        self.changed();
        // Told at once: the others are to know of the replica.
        self.told_at = None;
        Ok(Reply::ok())
    }

    fn change_slots(&mut self, change: SlotChange, slots: &[Slot]) -> Result<Reply, Reply> {
        let view = &mut self.view;
        let adding = change == SlotChange::Add;

        if adding && view.me.is_replica() {
            return Err(error("ERR A replica serves no slots of its own"));
        }

        for &slot in slots {
            let refused = match (change, view.owner(slot)) {
                (SlotChange::Add, Some(_)) => "busy",
                (SlotChange::Remove, None) => "unassigned",
                _ => continue,
            };
            let why = format!("ERR Slot {} is already {refused}", slot.get());
            return Err(error(why));
        }

        for &slot in slots {
            // One that is another's is only its to give up.
            view.me.slots.set(slot, adding);
        }

        self.changed();
        Ok(Reply::ok())
    }

    fn flush_slots(&mut self, keys: usize) -> Result<Reply, Reply> {
        if keys > 0 {
            return Err(error("ERR DB must be empty to perform CLUSTER FLUSHSLOTS."));
        }

        self.view.me.slots = Slots::default();
        self.changed();
        Ok(Reply::ok())
    }

    fn set_config_epoch(&mut self, epoch: Epoch) -> Result<Reply, Reply> {
        let view = &mut self.view;

        if !view.others.is_empty() {
            return Err(error(
                "ERR The user can assign a config epoch only when the node does not know any \
                 other node.",
            ));
        }

        if view.me.epoch != Epoch::default() {
            return Err(error("ERR Node config epoch is already non-zero"));
        }

        view.me.epoch = epoch;
        view.current_epoch = view.current_epoch.max(epoch);
        self.changed();
        Ok(Reply::ok())
    }

    fn bump_epoch(&mut self) -> Reply {
        // Nothing to do if no other has as high an epoch.
        if self.view.highest_alone() {
            return Reply::Simple("STILL");
        }

        self.view.take_new_epoch();
        self.changed();
        Reply::Simple("BUMPED")
    }
}

impl Store {
    /// `CLUSTER subcommand ...` of `id`.
    pub(in crate::server) fn cluster_command(&mut self, id: ClientId, args: &[Bytes]) -> Reply {
        let [_, sub, rest @ ..] = args else {
            return error("ERR wrong number of arguments for 'cluster' command");
        };
        let sub = String::from_utf8_lossy(sub).to_ascii_uppercase();

        // This one needs no cluster.
        if let ("KEYSLOT", [key]) = (sub.as_str(), rest) {
            return Reply::Int(Slot::of(key).get().into());
        }

        let known = table::lookup(b"CLUSTER").is_some_and(|spec| {
            let known = spec.command.subcommands();
            known.contains(&sub.as_str())
        });

        // As Valkey, a word that means nothing is told of first.
        if self.cluster.is_none() && known {
            return error("ERR This instance has cluster support disabled");
        }

        if !known {
            return unknown(&sub);
        }

        Request::parse(&sub, rest)
            .and_then(|request| self.in_cluster(id, request))
            .unwrap_or_else(|refused| refused)
    }

    /// Does what is asked of a server of a cluster.
    fn in_cluster(&mut self, id: ClientId, request: Request) -> Result<Reply, Reply> {
        let keys = self.dbs[DbIndex::FIRST].dict.len();
        let offset = self.offset();
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let view = &mut cluster.view;

        // A replica that is reset drops what it copied.
        let mut flush = false;

        let reply = match request {
            // Answered at once: neither changes anything to save here.
            Request::Gossip { meet, you, records } => {
                return Ok(self.gossip(id, meet, you, records));
            }
            Request::Publish { channel, message } => {
                return Ok(int(self.pubsub.publish(channel, message)));
            }
            Request::AskVote {
                epoch,
                candidate,
                primary,
                forced,
            } => return Ok(self.cluster_vote(epoch, candidate, primary, forced)),
            Request::Failover(mode) => return self.manual_failover(mode),
            Request::HoldFor(replica) => return self.hold_for_replica(replica),
            Request::MigrateSlots(groups) => return cluster.migrate_slots(groups),
            Request::CancelMigrations => return cluster.cancel_migrations(),
            Request::GetMigrations => return Ok(cluster.migrations()),
            Request::ImportSlots(source, slots) => return self.begin_import(id, source, slots),
            Request::TakeSlots => return self.take_slots(id),
            Request::MyId => bulk(view.me.id.to_string()),
            Request::MyShardId => bulk(view.me.shard.to_string()),
            Request::Info => bulk(cluster_info(cluster)),
            Request::Nodes => bulk(nodes(cluster)),
            Request::Meet(ip, port) => {
                cluster
                    .meeting
                    .insert(Address::new(ip.to_string(), port), Instant::now());
                Reply::ok()
            }
            Request::Forget(id) => cluster.forget(id)?,
            Request::Reset(reset) => {
                flush = cluster.reset(reset, keys)?;
                Reply::ok()
            }
            Request::Slots => slots(cluster),
            Request::Shards => shards(cluster, offset.get()),
            Request::Replicas(id) => {
                let known = view.member(id);
                let known = known.ok_or_else(|| error("ERR Unknown node"))?;

                if known.is_replica() {
                    return Err(error("ERR The specified node is not a master"));
                }

                let line = |m: &Member| bulk(node_line(cluster, m).trim_end());
                Reply::Array(cluster.view.replicas(id).map(line).collect())
            }
            Request::FailureReports(id) => {
                if view.member(id).is_none() {
                    return Err(error(format!("ERR Unknown node {id}")));
                }

                let voters = view.voters().collect();
                let reports = cluster.health.reports_of(id, &voters, cluster.timeout);
                int(reports)
            }
            Request::FlushSlot(slot) => {
                if view.me.is_replica() {
                    return Err(error(
                        "READONLY You can't write against a read only replica.",
                    ));
                }

                let mut slots = Slots::default();
                slots.set(slot, true);
                self.drop_slots(&slots);
                return Ok(Reply::ok());
            }
            Request::Replicate(id) => cluster.replicate(id, keys)?,
            Request::CountKeys(slot) => int(self.dbs[DbIndex::FIRST].dict.slot_len(slot)),
            Request::GetKeys(slot, count) => {
                let found = self.dbs[DbIndex::FIRST].dict.slot(slot).take(count);
                Reply::Array(found.map(|(key, _)| Reply::Bulk(key.to_vec())).collect())
            }
            Request::ChangeSlots(change, slots) => cluster.change_slots(change, &slots)?,
            Request::FlushSlots => cluster.flush_slots(keys)?,
            Request::SetConfigEpoch(epoch) => cluster.set_config_epoch(epoch)?,
            Request::BumpEpoch => cluster.bump_epoch(),
            Request::SetSlot(slot, state) => {
                match self.set_slot(slot, state)? {
                    Save::Now => self.save_cluster(),
                    Save::BeforeReply => self.save_cluster_behind(),
                    Save::Later => {}
                }

                self.redirect_blocked();
                return Ok(Reply::ok());
            }
            Request::SaveConfig => {
                cluster.dirty = true;
                Reply::ok()
            }
        };
        cluster.assess();
        self.save_cluster();
        self.take_role();

        if flush && let Some(spec) = table::lookup(b"FLUSHALL") {
            self.run_on_data(DbIndex::FIRST, spec, &[b"FLUSHALL".to_vec()]);
        }

        Ok(reply)
    }
}
