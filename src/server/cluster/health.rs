//! Which members have failed, which replica takes over, and whom this server
//! therefore copies.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::time::{Duration, Instant};

use super::manual::{Manual, Stage};
use super::note::Note;
use super::{Answer, Cluster, error};
use crate::cluster::{Member, NodeId, View};
use crate::position::{Epoch, Offset};
use crate::replication;
use crate::resp::Reply;
use crate::server::Store;
use crate::slot::SLOTS;

/// What this server knows of the others' being there, and of an election.
#[derive(Default)]
pub(super) struct Health {
    /// When each member last answered or asked, by id.
    pub heard: HashMap<NodeId, Instant>,
    /// Since when each is waited for: its last word, or when it was learned of.
    since: HashMap<NodeId, Instant>,
    /// Who else says a member is out of reach, and when it last said so.
    reports: HashMap<NodeId, HashMap<NodeId, Instant>>,
    /// Those that a majority of the voters cannot reach.
    pub failed: HashSet<NodeId>,
    /// How far the data of each member goes, as it last said.
    pub offsets: HashMap<NodeId, Offset>,
    /// When a replica of each primary last had this server's vote.
    voted_for: HashMap<NodeId, Instant>,
    pub(super) election: Option<Election>,
    /// A failover of this replica asked for by hand.
    pub(super) manual: Option<Manual>,
    /// Until when this primary holds writes back for a replica to take over.
    pub(super) held_until: Option<Instant>,
    /// Keys are refused: not every slot is served by a member that is there, or
    /// this server is cut off from most of those that serve.
    pub down: bool,
    /// The periodic work is overdue after this: the process stood still, and may
    /// have been replaced meanwhile.
    pub stale_at: Option<Instant>,
    /// A server that was cut off takes no keys before this: what it hears first
    /// may have been said before it was replaced.
    rejoined_at: Option<Instant>,
}

/// The longest wait after having been cut off.
const REJOIN: Duration = Duration::from_secs(2);

/// The least time without the periodic work that counts as having stood still.
const STALL: Duration = Duration::from_millis(500);

/// The try of this replica to take over.
pub(super) struct Election {
    /// When to ask for votes.
    at: Instant,
    /// The epoch asked for, once asked.
    epoch: Option<Epoch>,
    votes: HashSet<NodeId>,
}

fn majority(voters: usize) -> usize {
    voters / 2 + 1
}

/// Below `limit`, and unlikely to be what another server draws.
fn random_below(limit: Duration) -> Duration {
    let random = RandomState::new().hash_one(0_u8);
    let limit = u64::try_from(limit.as_millis()).unwrap_or(u64::MAX).max(1);
    Duration::from_millis(random % limit)
}

impl Health {
    /// Notes that the periodic work runs. After a stall, what was heard before
    /// it no longer counts. Returns whether there was one.
    pub fn tend(&mut self, timeout: Duration) -> bool {
        let now = Instant::now();
        let stalled = self.stale_at.is_some_and(|at| now >= at);

        if stalled {
            self.heard.clear();
        }

        self.stale_at = Some(now + timeout.max(STALL));
        stalled
    }

    /// Takes in a member's word, which also says it is there.
    pub fn hear_from(&mut self, id: NodeId) {
        let now = Instant::now();
        self.heard.insert(id, now);
        self.since.insert(id, now);
    }

    /// Takes in what `sender` adds to the records.
    pub fn take_note(&mut self, sender: NodeId, note: Note) {
        match note {
            Note::Offset(offset) => {
                self.offsets.insert(sender, offset);
            }
            Note::Failing(ids) => {
                // What it no longer lists, it reaches again.
                self.reports.values_mut().for_each(|by| {
                    by.remove(&sender);
                });

                for id in ids {
                    let by = self.reports.entry(id).or_default();
                    by.insert(sender, Instant::now());
                }
            }
            // Only a replica of the sender has a use for these.
            Note::Moving(_) => {}
        }
    }

    /// Whether this server itself has waited too long for `id`.
    pub fn suspects(&self, id: NodeId, timeout: Duration) -> bool {
        self.since
            .get(&id)
            .is_some_and(|since| since.elapsed() > timeout)
    }

    /// How many of the voters have lately said that they cannot reach `id`.
    pub fn reports_of(&self, id: NodeId, voters: &HashSet<NodeId>, timeout: Duration) -> usize {
        let others = self.reports.get(&id).into_iter().flatten();
        others
            .filter(|(by, at)| voters.contains(by) && at.elapsed() <= timeout * 2)
            .count()
    }

    /// Works out who has failed, and whether keys can be served.
    pub fn assess(&mut self, view: &View, timeout: Duration) {
        let now = Instant::now();

        for id in view.others.keys() {
            self.since.entry(*id).or_insert(now);
        }

        self.since.retain(|id, _| view.others.contains_key(id));
        self.reports.retain(|&id, _| view.member(id).is_some());
        let voters: HashSet<NodeId> = view.voters().collect();
        let needed = majority(voters.len());
        let failed: HashSet<NodeId> = view
            .others
            .keys()
            .filter(|&&id| self.suspects(id, timeout))
            .filter(|&&id| {
                let agreeing = self.reports_of(id, &voters, timeout);
                let mine = usize::from(voters.contains(&view.me.id));
                agreeing + mine >= needed
            })
            .copied()
            .collect();

        for id in failed.difference(&self.failed) {
            eprintln!("mq-kv: cluster member {id} has failed");
        }

        self.failed = failed;
        let reached = voters.iter().filter(|&&id| {
            id == view.me.id
                || self
                    .heard
                    .get(&id)
                    .is_some_and(|at| at.elapsed() <= timeout)
        });
        let cut_off = reached.count() < needed;

        // Only one that would take writes has to wait.
        if cut_off && voters.contains(&view.me.id) {
            self.rejoined_at = Some(now + timeout.min(REJOIN));
        }

        self.down = view.assigned() < SLOTS
            || voters.iter().any(|id| self.failed.contains(id))
            || cut_off
            || self.rejoined_at.is_some_and(|at| now < at);
    }
}

impl Store {
    /// Stands for the primary of this replica if it has failed.
    pub(super) fn elect(&mut self) {
        let offset = self.data_position().1;
        // Only one that holds the data may take over.
        let holds_data = self.backlog.is_some();
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let pause = cluster.round();
        let view = &mut cluster.view;
        // Asked for by hand, the primary need not have failed.
        let forced = cluster
            .health
            .manual
            .is_some_and(|m| m.stage == Stage::Voting);
        let lost = view.me.primary.filter(|&primary| {
            (holds_data || forced)
                && view.copied == Some(view.me.shard)
                && (forced || cluster.health.failed.contains(&primary))
                && !view.served(primary).is_empty()
        });
        let Some(primary) = lost else {
            cluster.health.election = None;
            return;
        };

        let patience = (cluster.timeout * 2).max(Duration::from_secs(2));
        let now = Instant::now();
        let election = cluster.health.election.get_or_insert_with(|| {
            // Those with more of the data go first.
            let ahead = view.replicas(primary).filter(|m| {
                let theirs = cluster.health.offsets.get(&m.id).copied();
                let theirs = theirs.unwrap_or_default();
                m.id != view.me.id && (theirs, &view.me.id) > (offset, &m.id)
            });
            let rank = u32::try_from(ahead.count()).unwrap_or(u32::MAX);
            let mut delay =
                pause + random_below(pause) + pause.saturating_mul(rank.saturating_mul(2));

            // Only one replica was asked: there is nobody to wait for.
            if forced {
                delay = Duration::ZERO;
            }

            Election {
                at: now + delay,
                epoch: None,
                votes: HashSet::new(),
            }
        });

        if now < election.at {
            return;
        }

        if election.epoch.is_some() {
            // Not enough said yes: try again. Asked for by hand, it is soon: those
            // who said no may not have heard yet that this is a replica.
            let patience = if forced { pause * 2 } else { patience };

            if now > election.at + patience {
                cluster.health.election = None;
            }

            return;
        }

        view.current_epoch = view.current_epoch.next();
        view.voted = view.current_epoch;
        election.epoch = Some(view.current_epoch);
        cluster.dirty = true;
        let mut question: Vec<_> = [
            "CLUSTER",
            "VOTE-REQUEST",
            &view.current_epoch.to_string(),
            &view.me.id.to_string(),
            &primary.to_string(),
        ]
        .map(|word| word.as_bytes().to_vec())
        .to_vec();

        if forced {
            question.push(b"FORCE".to_vec());
        }

        for voter in view.voters().filter_map(|id| view.others.get(&id)) {
            let Some(address) = voter.address() else {
                continue;
            };
            let id = voter.id;
            let (question, answer_to) = (question.clone(), cluster.answer_to.clone());
            let credentials = self.config.primary.clone();

            std::thread::spawn(move || {
                let Ok(reply) = replication::ask(&address, &credentials, &question) else {
                    return;
                };

                if let [word, epoch] = reply.as_slice()
                    && let Some(epoch) = super::number(epoch)
                {
                    let _ = answer_to.send(Answer::Vote {
                        from: id,
                        granted: word == b"yes",
                        epoch,
                    });
                }
            });
        }
    }

    /// Counts a vote for this replica, which takes over once it has most.
    pub(super) fn count_vote(&mut self, from: NodeId, granted: bool, epoch: Epoch) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };

        // One that says no may know of later epochs: the next try is beyond them.
        if !granted {
            if epoch > cluster.view.current_epoch {
                cluster.view.current_epoch = epoch;
                cluster.dirty = true;
            }

            return;
        }
        let needed = majority(cluster.view.size());
        let Some(election) = &mut cluster.health.election else {
            return;
        };

        if election.epoch != Some(epoch) {
            return;
        }

        election.votes.insert(from);

        if election.votes.len() < needed {
            return;
        }

        self.win(epoch);
    }

    /// Takes the place of the primary this replica copies, as of `epoch`.
    pub(super) fn win(&mut self, epoch: Epoch) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        cluster.health.election = None;
        cluster.health.manual = None;
        cluster.view.take_over(epoch);
        cluster.dirty = true;
        // Told at once, so that the clients are sent here.
        cluster.told_at = None;
        eprintln!("mq-kv: took over from the primary, in epoch {epoch}");
        self.save_cluster();
        self.promote();
    }

    /// Answers a replica of a failed primary that asks to take over.
    pub(super) fn cluster_vote(
        &mut self,
        epoch: Epoch,
        candidate: NodeId,
        primary: NodeId,
        forced: bool,
    ) -> Reply {
        let Some(cluster) = &mut self.cluster else {
            return error("ERR This instance has cluster support disabled");
        };
        let view = &mut cluster.view;
        let recently = cluster
            .health
            .voted_for
            .get(&primary)
            .is_some_and(|at| at.elapsed() < cluster.timeout * 2);
        let grant = !view.me.is_replica()
            && !view.served(view.me.id).is_empty()
            && epoch >= view.current_epoch
            && epoch > view.voted
            // Asked for by hand, neither the failure nor the wait applies.
            && (forced || (!recently && cluster.health.failed.contains(&primary)))
            && view
                .others
                .get(&candidate)
                .is_some_and(|m| m.primary == Some(primary));
        let mut word = "no";

        if grant {
            (view.voted, view.current_epoch) = (epoch, epoch);

            // A vote that could be forgotten could be given twice.
            match cluster.file.write(&view.file_text()) {
                Ok(()) => {
                    word = "yes";
                    cluster.health.voted_for.insert(primary, Instant::now());
                }
                Err(e) => super::cannot_write(&cluster.file, &e),
            }
        }

        let answer = [word.to_string(), cluster.view.current_epoch.to_string()];
        Reply::Array(
            answer
                .into_iter()
                .map(|w| Reply::Bulk(w.into_bytes()))
                .collect(),
        )
    }

    /// Makes the server copy whom the view says it is a replica of, and only then.
    pub(super) fn take_role(&mut self) {
        // Whom the link that is up goes to, which may not yet be whom the view
        // says.
        let up = self.upstream.as_ref().is_some_and(|u| u.up);
        let copying = self.primary.clone().filter(|_| up);
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let view = &mut cluster.view;

        if view.follow_shard() {
            cluster.dirty = true;
        }

        let Some(primary) = view.me.primary else {
            if self.primary.is_some() {
                self.promote();
            }

            return;
        };
        let address = view.others.get(&primary).and_then(Member::address);

        if address.is_some() && address == copying {
            if view.copied != Some(view.me.shard) {
                view.copied = Some(view.me.shard);
                cluster.dirty = true;
            }

            return;
        }

        if let Some(address) = address
            && self.primary.as_ref() != Some(&address)
        {
            if self.primary.is_none() {
                // Those who wait here for keys ask again, and are sent on.
                self.step_down();
            }

            self.follow(address);
        }
    }

    /// What only this server can say, to be told with the records.
    pub(super) fn notes(&self, cluster: &Cluster) -> [Vec<u8>; 3] {
        let others = cluster.view.others.keys().copied();
        let failing = others.filter(|&id| cluster.health.suspects(id, cluster.timeout));
        let notes = [
            Note::Offset(self.data_position().1),
            Note::Failing(failing.collect()),
            Note::Moving(cluster.view.moving.clone()),
        ];
        notes.map(|note| note.to_string().into_bytes())
    }
}
