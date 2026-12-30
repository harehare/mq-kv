//! The side that gives slots up.

use std::sync::mpsc::{Receiver, SyncSender, channel, sync_channel};
use std::time::{Duration, Instant};

use super::wire::{self, Trouble};
use super::{Direction, ranges, serves_all};
use crate::cluster::{NodeId, Slots};
use crate::command::{Logged, table};
use crate::db::{Bytes, DbIndex};
use crate::resp;
use crate::server::Store;
use crate::server::copy::{Copying, empties};

/// The longest that writes are held back while the last is sent.
const HOLD: Duration = Duration::from_secs(10);
/// What may wait to be sent once writes are held back for it.
const NEARLY: usize = 256 * 1024;
/// More than this waiting means that writes come faster than they can be sent.
const BEHIND: usize = 64 * 1024 * 1024;

/// How far the slots that are going have got.
#[derive(Clone, Copy)]
enum Stage {
    /// Some keys are still to be copied.
    Copying,
    /// All keys are copied, and what changes follows them.
    CatchingUp,
    /// Writes are held back while the last of it is sent.
    HandingOver { until: Instant },
    /// The other has been told to take the slots, and may have done so.
    Told { until: Instant },
}

impl Stage {
    /// Until when writes are held back, if they are.
    fn held_until(self) -> Option<Instant> {
        match self {
            Self::Copying | Self::CatchingUp => None,
            Self::HandingOver { until } | Self::Told { until } => Some(until),
        }
    }
}

pub(super) struct Export {
    pub(super) target: NodeId,
    pub(super) slots: Slots,
    copying: Copying,
    /// What is to be sent next.
    pending: Vec<u8>,
    stage: Stage,
    chunks: SyncSender<Vec<u8>>,
    /// What came of each chunk.
    reports: Receiver<Result<(), Trouble>>,
    /// A chunk is on its way.
    sending: bool,
}

impl Export {
    pub(super) fn held_until(&self) -> Option<Instant> {
        self.stage.held_until()
    }

    /// Whether it is too late to keep the slots back.
    pub(super) fn is_told(&self) -> bool {
        matches!(self.stage, Stage::Told { .. })
    }

    /// What `GETSLOTMIGRATIONS` calls where it has got.
    pub(super) fn state(&self) -> &'static str {
        match self.stage {
            Stage::Copying => "snapshotting",
            Stage::CatchingUp => "streaming",
            Stage::HandingOver { .. } | Stage::Told { .. } => "handing-over",
        }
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
                        if let Stage::Told { until } = export.stage {
                            export.stage = Stage::HandingOver { until };
                        }

                        failure = Some(why);
                    }
                    Err(Trouble::Lost(e)) => failure = Some(e.to_string()),
                }
            }

            let told = matches!(export.stage, Stage::Told { .. });
            // It may also be heard from the others that it has them.
            let answered = !export.sending && failure.is_none();

            if told && (answered || serves_all(view, export.target, &export.slots)) {
                self.finish_export();
                continue;
            }

            let timed_out = export
                .stage
                .held_until()
                .is_some_and(|at| Instant::now() >= at);
            let kept = !view.me.is_replica() && serves_all(view, view.me.id, &export.slots);

            // Told to take them, the other may have done so: only hearing from it,
            // or a long silence, tells.
            if told {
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

            if matches!(export.stage, Stage::Copying)
                && !export.copying.advance(&self.dbs, &mut export.pending)
            {
                export.stage = Stage::CatchingUp;
            }

            if matches!(export.stage, Stage::CatchingUp) && export.pending.len() <= NEARLY {
                let until = Instant::now() + HOLD;
                export.stage = Stage::HandingOver { until };
            }

            let (chunk, next) = match export.stage {
                _ if !export.pending.is_empty() => {
                    (std::mem::take(&mut export.pending), export.stage)
                }
                Stage::HandingOver { until } => (wire::take(), Stage::Told { until }),
                // Nothing of this part was in the slots.
                _ => continue,
            };

            if export.chunks.try_send(chunk).is_err() {
                self.fail_export("the connection was lost".into());
                continue;
            }

            export.sending = true;
            export.stage = next;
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
        // It has much to take in at a time, and may be slow to make it durable.
        std::thread::spawn(move || {
            wire::send(
                &address,
                &credentials,
                HOLD,
                &to_send,
                &report,
                waker.as_deref(),
            );
        });
        // Alone, so that it is answered before anything is sent for the slots.
        let sending = chunks.try_send(pending).is_ok();
        cluster.transfers.export = Some(Export {
            target,
            copying: Copying::of(slots.clone()),
            slots,
            pending: Vec::new(),
            stage: Stage::Copying,
            chunks,
            reports,
            sending,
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

        for slot in slots.iter() {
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
    pub(in crate::server::cluster) fn drop_slots(&mut self, slots: &Slots) {
        let db = DbIndex::FIRST;

        for slot in slots.iter() {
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
}
