//! Moves a spare replica to a primary that has lost all of its own.

use std::time::{Duration, Instant};

use super::Cluster;
use crate::cluster::{NodeId, View};

/// How long a primary has to be without a replica before one moves to it.
const DELAY: Duration = Duration::from_secs(5);

/// The primary that this server, a replica, is the one to move to: one that
/// serves slots and has had a replica, but has none that works. It is moved to
/// only from a primary that has the most of them, and keeps `barrier`.
fn destination(view: &View, failed: impl Fn(NodeId) -> bool, barrier: usize) -> Option<NodeId> {
    let mine = view.me.primary.filter(|&id| !failed(id))?;
    let replicas: Vec<(NodeId, NodeId)> = view
        .members()
        .filter(|m| !failed(m.id))
        .filter_map(|m| Some((m.primary?, m.id)))
        .collect();
    let working = |primary: NodeId| {
        replicas
            .iter()
            .filter(move |(of, _)| *of == primary)
            .map(|&(_, id)| id)
    };
    let count = working(mine).count();
    let primaries = || view.members().filter(|m| !m.is_replica());

    if count <= barrier || primaries().any(|p| working(p.id).count() > count) {
        return None;
    }

    // Of all that could go, one does.
    let first = primaries()
        .filter(|p| working(p.id).count() == count)
        .flat_map(|p| working(p.id))
        .min();

    if first != Some(view.me.id) {
        return None;
    }

    primaries()
        .filter(|p| !failed(p.id) && !view.served(p.id).is_empty())
        .filter(|p| working(p.id).next().is_none())
        // Another of its shard is a replica it had, or the one it took over from.
        .filter(|p| view.members().any(|m| m.id != p.id && m.shard == p.shard))
        .map(|p| p.id)
        .min()
}

impl Cluster {
    /// Moves this replica to a primary that has been left with none, when it is
    /// the one to go.
    pub(super) fn adopt_orphan(&mut self) {
        let Some(barrier) = self.spare_beyond else {
            return;
        };
        let failed = |id| self.health.failed.contains(&id);
        let orphan = (!self.health.down)
            .then(|| destination(&self.view, failed, barrier))
            .flatten();
        let Some(orphan) = orphan else {
            self.orphaned = None;
            return;
        };

        match self.orphaned {
            Some((id, since)) if id == orphan => {
                if since.elapsed() >= DELAY {
                    self.orphaned = None;

                    if self.replicate(orphan, 0).is_ok() {
                        eprintln!("mq-kv: moved to {orphan}, which had no replica left");
                    }
                }
            }
            _ => self.orphaned = Some((orphan, Instant::now())),
        }
    }
}
