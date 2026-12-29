//! Telling the others what this server knows, and taking in what they tell.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

use super::note::{Gossip, Note};
use super::{Cluster, error};
use crate::address::Address;
use crate::cluster::{Member, NodeId};
use crate::db::Bytes;
use crate::position::{Epoch, Offset};
use crate::replication;
use crate::resp::Reply;
use crate::server::{ClientId, Store};

/// How often each other member is told what this one knows.
const ROUND: Duration = Duration::from_millis(500);

/// What came of asking another member.
pub(super) enum Answer {
    Gossip {
        from: Address,
        /// The records it sent back, its own first.
        records: Option<Vec<Bytes>>,
    },
    Vote {
        from: NodeId,
        granted: bool,
        epoch: Epoch,
    },
    /// The primary holds writes back for this replica to take over.
    Paused { from: NodeId, offset: Offset },
}

impl Cluster {
    /// What this server says of itself and those it knows.
    fn records(&self) -> impl Iterator<Item = Bytes> {
        self.view.members().map(|m| m.record().into_bytes())
    }

    /// Takes in a member's own record and what it passes on. `from` is the
    /// address it was heard at.
    pub(super) fn hear(&mut self, gossip: Gossip, from: &str) -> Option<()> {
        let Gossip {
            mut sender,
            passed_on,
            notes,
        } = gossip;

        if sender.ip.is_empty() {
            sender.ip = from.to_string();
        }

        let now = Instant::now();
        self.banned.retain(|_, until| *until > now);

        if self.banned.contains_key(&sender.id) {
            return None;
        }

        self.health.hear_from(sender.id);

        for note in notes {
            match note {
                // A replica keeps its primary's moves, to go on with them in its
                // place.
                Note::Moving(moves) if self.view.me.primary == Some(sender.id) => {
                    if self.view.moving != moves {
                        self.view.moving = moves;
                        self.dirty = true;
                    }
                }
                note => self.health.take_note(sender.id, note),
            }
        }

        for member in std::iter::once(sender).chain(passed_on) {
            if !self.banned.contains_key(&member.id) {
                self.dirty |= self.view.learn(member);
            }
        }

        Some(())
    }

    /// How often each other member is told what this one knows.
    pub(super) fn round(&self) -> Duration {
        // Several times within the time a silent member is given.
        ROUND.min(self.timeout / 4)
    }
}

impl Store {
    /// Tells every other member what this one knows, when it is time.
    pub(super) fn gossip_round(&mut self) {
        let Some(cluster) = &self.cluster else {
            return;
        };

        if cluster
            .told_at
            .is_none_or(|at| at.elapsed() >= cluster.round())
        {
            let notes = self.notes(cluster);
            let Some(cluster) = &mut self.cluster else {
                return;
            };
            cluster.told_at = Some(Instant::now());
            let known = cluster.view.others.values().filter_map(Member::address);
            let mut addresses: HashMap<Address, &str> =
                known.map(|address| (address, "PING")).collect();
            addresses.extend(cluster.meeting.keys().map(|a| (a.clone(), "MEET")));
            let mut records: Vec<Bytes> = cluster.records().collect();
            records.extend(notes);

            for (address, word) in addresses {
                if !cluster.asking.insert(address.clone()) {
                    continue;
                }

                // The other learns from this where it is itself.
                let head = [b"CLUSTER".as_slice(), b"GOSSIP", word.as_bytes()];
                let mut question: Vec<Bytes> = head.map(<[u8]>::to_vec).to_vec();
                question.push(address.host.clone().into_bytes());
                question.extend_from_slice(&records);
                let credentials = self.config.primary.clone();
                let answer_to = cluster.answer_to.clone();

                std::thread::spawn(move || {
                    let records = replication::ask(&address, &credentials, &question).ok();
                    let _ = answer_to.send(Answer::Gossip {
                        from: address,
                        records,
                    });
                });
            }
        }
    }

    /// What another member tells, answered with what this one knows.
    pub(super) fn gossip(
        &mut self,
        id: ClientId,
        meet: bool,
        you: &[u8],
        records: &[Bytes],
    ) -> Reply {
        let seen = self.sessions.get(&id).map(|s| s.addr.as_str());
        let from = seen
            .and_then(|addr| addr.parse::<SocketAddr>().ok())
            .map_or_else(String::new, |addr| addr.ip().to_string());
        let Some(cluster) = &mut self.cluster else {
            return error("ERR This instance has cluster support disabled");
        };
        let Some(gossip) = Gossip::parse(records) else {
            return error("ERR invalid cluster records");
        };

        // Strangers are only heard when they were told to meet this one.
        if !meet && !cluster.view.others.contains_key(&gossip.sender.id) {
            return error("ERR unknown node");
        }

        // Where others reach this server, if it could not tell itself.
        if let Ok(you) = std::str::from_utf8(you)
            && cluster.view.me.ip.is_empty()
            && you.parse::<IpAddr>().is_ok()
        {
            cluster.view.me.ip = you.to_string();
            cluster.view.changed();
            cluster.dirty = true;
        }

        if cluster.hear(gossip, &from).is_none() {
            return error("ERR forgotten node");
        }

        cluster.assess();
        let Some(cluster) = &self.cluster else {
            return error("ERR This instance has cluster support disabled");
        };
        let records = cluster.records().chain(self.notes(cluster));
        Reply::Array(records.map(Reply::Bulk).collect())
    }
}
