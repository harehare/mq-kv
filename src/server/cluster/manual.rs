//! `CLUSTER FAILOVER`: a replica takes over from a primary that is well. The
//! primary holds writes back and says how far its data goes; once the replica
//! has that much, it is voted in as after a failure, and nothing written is
//! lost.

use std::time::{Duration, Instant};

use super::{Answer, Cluster, error};
use crate::cluster::{Member, NodeId};
use crate::position::Offset;
use crate::replication;
use crate::resp::Reply;
use crate::server::Store;

/// How long a replica tries before giving up.
const TIMEOUT: Duration = Duration::from_secs(5);

/// How long the primary holds writes back: longer than the replica tries, so
/// that none is taken while it may still win.
const HOLD: Duration = Duration::from_secs(10);

/// What `CLUSTER FAILOVER` was told.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Mode {
    /// With the primary's help, losing nothing.
    Graceful,
    /// Voted in without the primary.
    Force,
    /// Taken without a vote.
    Takeover,
}

/// The attempt of this replica, asked for by hand.
#[derive(Debug, Clone, Copy)]
pub(super) struct Manual {
    /// When to give up.
    pub until: Instant,
    pub stage: Stage,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Stage {
    /// The primary has not answered.
    Asking,
    /// Waiting to have all that the primary had when it stopped writing.
    CatchingUp(Offset),
    /// Asking the others for their votes.
    Voting,
}

impl Store {
    /// `CLUSTER FAILOVER [FORCE|TAKEOVER]`
    pub(super) fn manual_failover(&mut self, mode: Mode) -> Result<Reply, Reply> {
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let view = &mut cluster.view;

        let Some(primary) = view.me.primary else {
            return Err(error("ERR You should send CLUSTER FAILOVER to a replica"));
        };
        let address = view.others.get(&primary).and_then(Member::address);

        if mode == Mode::Takeover {
            view.current_epoch = view.current_epoch.next();
            let epoch = view.current_epoch;
            self.win(epoch);
            return Ok(Reply::ok());
        }

        if view.copied != Some(view.me.shard) {
            return Err(error("ERR This replica has not copied its master yet"));
        }

        let until = Instant::now() + TIMEOUT;
        let stage = if mode == Mode::Force {
            Stage::Voting
        } else {
            let failed = cluster.health.failed.contains(&primary);
            let Some(address) = address.filter(|_| !failed) else {
                return Err(error(
                    "ERR Master is down or failed, please use CLUSTER FAILOVER FORCE",
                ));
            };
            let question: Vec<_> = ["CLUSTER", "MFSTART", &view.me.id.to_string()]
                .map(|word| word.as_bytes().to_vec())
                .to_vec();
            let answer_to = cluster.answer_to.clone();
            let credentials = self.config.primary.clone();

            std::thread::spawn(move || {
                let Ok(reply) = replication::ask(&address, &credentials, &question) else {
                    return;
                };

                if let [word, offset] = reply.as_slice()
                    && word == b"paused"
                    && let Some(offset) = super::number(offset)
                {
                    let _ = answer_to.send(Answer::Paused {
                        from: primary,
                        offset,
                    });
                }
            });
            Stage::Asking
        };

        cluster.health.election = None;
        cluster.health.manual = Some(Manual { until, stage });
        Ok(Reply::ok())
    }

    /// `CLUSTER MFSTART replica-id`, which a replica sends its primary: holds
    /// writes back and tells how far the data goes.
    pub(super) fn hold_for_replica(&mut self, replica: NodeId) -> Result<Reply, Reply> {
        let offset = self.offset();
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let view = &cluster.view;
        let mine = |m: &Member| m.primary == Some(view.me.id);

        if view.me.is_replica() || !view.others.get(&replica).is_some_and(mine) {
            return Err(error("ERR that is not a replica of this server"));
        }

        cluster.health.held_until = Some(Instant::now() + HOLD);
        eprintln!("mq-kv: holding writes back for replica {replica} to take over");
        let words = [b"paused".to_vec(), offset.to_string().into_bytes()];
        Ok(Reply::Array(words.map(Reply::Bulk).into()))
    }

    /// Goes on with a failover asked for by hand, as far as it can.
    pub(super) fn tend_manual_failover(&mut self) {
        let offset = self.data_position().1;
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let health = &mut cluster.health;
        let Some(manual) = &mut health.manual else {
            return;
        };

        if manual.until <= Instant::now() || !cluster.view.me.is_replica() {
            if cluster.view.me.is_replica() {
                eprintln!("mq-kv: gave up the failover that was asked for");
            }

            health.manual = None;
            health.election = None;
        } else if let Stage::CatchingUp(needed) = manual.stage
            && offset >= needed
        {
            manual.stage = Stage::Voting;
            health.election = None;
        }
    }

    /// When this primary stops holding writes back for a replica, if it does.
    pub(in crate::server) fn handover_end(&self) -> Option<Instant> {
        let cluster = self.cluster.as_ref()?;

        // Or slots are about to be given up.
        if let Some(until) = cluster.transfers.held_until() {
            return Some(until);
        }

        let until = cluster.health.held_until?;
        let view = &cluster.view;
        // Not once the replica has taken the slots.
        let serving = !view.me.is_replica() && !view.served(view.me.id).is_empty();
        (serving && until > Instant::now()).then_some(until)
    }
}

impl Cluster {
    /// Takes in what the primary said to `MFSTART`.
    pub(super) fn primary_paused(&mut self, from: NodeId, offset: Offset) {
        if self.view.me.primary == Some(from)
            && let Some(manual) = &mut self.health.manual
            && manual.stage == Stage::Asking
        {
            manual.stage = Stage::CatchingUp(offset);
        }
    }
}
