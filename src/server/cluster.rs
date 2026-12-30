//! Cluster mode: which commands this server takes, and what it tells of the
//! cluster. What the members are is in `crate::cluster`.

mod command;
mod file;
mod gossip;
mod health;
mod manual;
mod migration;
mod note;
mod orphan;
mod publish;
mod report;
mod request;
mod route;
mod transfer;

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel};
use std::time::{Duration, Instant};

use self::file::NodeFile;
use self::gossip::{Answer, Peer};
use self::health::Health;
use self::note::Gossip;
use super::Store;
use crate::address::Address;
use crate::cluster::{Member, NodeId, View};
use crate::resp::Reply;

/// Silent for longer than this, a member counts as out of touch.
const OUT_OF_TOUCH: Duration = Duration::from_secs(5);

fn cannot_write(file: &NodeFile, e: &io::Error) {
    eprintln!("mq-kv: cannot write {}: {e}", file.path().display());
}

/// What makes this server one of a cluster.
pub(super) struct Cluster {
    pub view: View,
    /// Where it is kept.
    file: NodeFile,
    /// The view differs from the file.
    dirty: bool,
    /// Told to meet and not heard from yet, and since when.
    meeting: HashMap<Address, Instant>,
    health: Health,
    /// The view's revision when those waiting were last looked at.
    seen_revision: u64,
    /// How long a member may be silent before it is taken to have failed.
    timeout: Duration,
    /// Members that `FORGET` named, and until when.
    banned: HashMap<NodeId, Instant>,
    /// A replica may move to a primary left with none if its own keeps this
    /// many; `None` never moves it.
    spare_beyond: Option<usize>,
    /// Slots on their way in one step.
    pub(super) transfers: transfer::Transfers,
    /// The primary seen without a replica, and since when.
    orphaned: Option<(NodeId, Instant)>,
    /// Those this one tells, by where they are.
    peers: HashMap<Address, Peer>,
    /// When the others were last told; `None` to tell them at once.
    told_at: Option<Instant>,
    answers: Receiver<Answer>,
    answer_to: Sender<Answer>,
    /// To the thread that passes published messages on; made when first needed.
    messages: Option<SyncSender<(Vec<Address>, Vec<u8>)>>,
}

impl Cluster {
    fn connected(&self, id: NodeId) -> bool {
        id == self.view.me.id
            || self
                .health
                .heard
                .get(&id)
                .is_some_and(|at| at.elapsed() < OUT_OF_TOUCH.min(self.timeout))
    }

    fn assess(&mut self) {
        self.health.assess(&self.view, self.timeout);
    }
}

fn error(message: impl Into<String>) -> Reply {
    Reply::Error(message.into())
}

fn bulk(s: impl AsRef<str>) -> Reply {
    Reply::Bulk(s.as_ref().as_bytes().to_vec())
}

fn unknown(sub: &str) -> Reply {
    error(format!(
        "ERR unknown subcommand or wrong number of arguments for '{}'",
        sub.to_lowercase()
    ))
}

fn number<T: std::str::FromStr>(arg: &[u8]) -> Option<T> {
    std::str::from_utf8(arg).ok()?.parse().ok()
}

fn int(n: impl TryInto<i64>) -> Reply {
    Reply::Int(n.try_into().unwrap_or(i64::MAX))
}

impl Store {
    /// Makes this server, listening at `addr`, one of a cluster, as `file` says if
    /// it is there. `announced` is where clients reach it, if not there.
    pub fn join_cluster(
        &mut self,
        file: PathBuf,
        addr: SocketAddr,
        announced: Option<IpAddr>,
        timeout: Duration,
        spare_beyond: Option<usize>,
    ) -> io::Result<()> {
        // Nobody is reached at `0.0.0.0`.
        let ip = announced
            .or(Some(addr.ip()).filter(|ip| !ip.is_unspecified()))
            .map_or(String::new(), |ip| ip.to_string());
        let view = match View::load(&file)? {
            Some(mut view) => {
                let me = &mut view.me;

                if (announced.is_some() && me.ip != ip) || me.port != addr.port() {
                    (me.ip, me.port) = (ip, addr.port());
                    view.changed();
                }

                view
            }
            None => View::alone(ip, addr.port()),
        };
        view.save(&file)?;
        let primary = view.me.primary.as_ref().and_then(|id| view.others.get(id));
        self.primary = primary.and_then(Member::address);
        let (answer_to, answers) = channel();
        let mut cluster = Cluster {
            view,
            file: NodeFile::new(file),
            dirty: false,
            meeting: HashMap::new(),
            health: Health::default(),
            seen_revision: 0,
            timeout,
            banned: HashMap::new(),
            spare_beyond,
            transfers: Default::default(),
            orphaned: None,
            peers: HashMap::new(),
            told_at: None,
            answers,
            answer_to,
            messages: None,
        };
        cluster.assess();
        self.cluster = Some(Box::new(cluster));
        Ok(())
    }

    /// Periodic work: takes in what the others answered, tells them what this
    /// server knows when it is time, and saves what changed.
    pub(super) fn tend_cluster(&mut self) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };

        let mut votes = Vec::new();
        // What waits here may be from before a stall.
        let stalled = cluster.health.tend(cluster.timeout);

        while let Ok(answer) = cluster.answers.try_recv() {
            let (from, records) = match answer {
                Answer::Gossip { from, records } => (from, records),
                Answer::Vote {
                    from,
                    granted,
                    epoch,
                } => {
                    votes.push((from, granted, epoch));
                    continue;
                }
                Answer::Paused { from, offset } => {
                    cluster.primary_paused(from, offset);
                    continue;
                }
            };
            if let Some(peer) = cluster.peers.get_mut(&from) {
                peer.asked = false;
            }

            if let Some(gossip) = records.filter(|_| !stalled).and_then(|r| Gossip::parse(&r))
                && cluster.hear(gossip, &from.host).is_some()
            {
                cluster.meeting.remove(&from);
            }
        }

        cluster
            .meeting
            .retain(|_, since| since.elapsed() < OUT_OF_TOUCH * 3);

        votes
            .into_iter()
            .for_each(|(from, granted, epoch)| self.count_vote(from, granted, epoch));
        self.gossip_round();
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        cluster.assess();
        cluster.adopt_orphan();
        self.tend_manual_failover();
        self.elect();
        self.take_role();
        self.redirect_blocked();
        self.save_cluster();
    }

    /// Writes the file if the view has changed.
    pub(super) fn save_cluster(&mut self) {
        let Some(cluster) = self.cluster.as_mut().filter(|c| c.dirty) else {
            return;
        };

        match cluster.file.write(&cluster.view.file_text()) {
            Ok(()) => cluster.dirty = false,
            // Tried again in a moment.
            Err(e) => cannot_write(&cluster.file, &e),
        }
    }

    /// Like `save_cluster`, but only the reply being made waits for it.
    pub(super) fn save_cluster_behind(&mut self) {
        let Some(waker) = self.waker.clone() else {
            return self.save_cluster();
        };

        if let Some(cluster) = self.cluster.as_mut().filter(|c| c.dirty) {
            let text = cluster.view.file_text();
            self.saving = Some(cluster.file.write_behind(text, waker));
            cluster.dirty = false;
        }
    }

    /// Takes the write of the node file the last reply must wait for.
    pub(super) fn take_saving(&mut self) -> Option<u64> {
        self.saving.take()
    }

    /// The last write of the node file that nothing needs to wait for any more.
    pub(super) fn saved(&mut self) -> u64 {
        let Some(cluster) = &mut self.cluster else {
            return u64::MAX;
        };
        // In this order, so that no failure goes with what is counted as done.
        let done = cluster.file.done();

        if let Some(e) = cluster.file.take_failure() {
            cannot_write(&cluster.file, &e);
            cluster.dirty = true;
        }

        done
    }

    /// The settings of a cluster, as they were at the start.
    pub(super) fn cluster_parameters(&self) -> Vec<(&'static str, String)> {
        let Some(cluster) = &self.cluster else {
            return vec![("cluster-enabled", "no".into())];
        };
        let file = cluster.file.path().file_name();
        let allowed = cluster.spare_beyond;
        vec![
            ("cluster-enabled", "yes".into()),
            (
                "cluster-config-file",
                file.map_or(String::new(), |f| f.to_string_lossy().into_owned()),
            ),
            (
                "cluster-node-timeout",
                cluster.timeout.as_millis().to_string(),
            ),
            (
                "cluster-allow-replica-migration",
                if allowed.is_some() { "yes" } else { "no" }.into(),
            ),
            (
                "cluster-migration-barrier",
                allowed.unwrap_or(1).to_string(),
            ),
            ("cluster-require-full-coverage", "yes".into()),
            ("cluster-allow-reads-when-down", "no".into()),
        ]
    }

    /// The `Cluster` section of `INFO`.
    pub(super) fn cluster_section(&self) -> String {
        format!("cluster_enabled:{}\r\n", u8::from(self.cluster.is_some()))
    }
}
