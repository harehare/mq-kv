//! What a `CLUSTER` command asks for, read in full before anything is done.

use super::manual::Mode;
use super::migration::SlotState;
use super::{error, number, unknown};
use crate::cluster::{NodeId, NotAnId, Slots};
use crate::position::Epoch;
use crate::slot::{SLOTS, Slot};
use crate::{db::Bytes, resp::Reply};
use std::net::IpAddr;

/// Whether slots are taken or given up.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum SlotChange {
    Add,
    Remove,
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Reset {
    /// Forgets the others and the slots.
    Soft,
    /// Becomes a new server as well.
    Hard,
}

pub(super) enum Request<'a> {
    Gossip {
        /// Whether the sender was told to meet this server, or knows it.
        meet: bool,
        /// Where the sender reached this server.
        you: &'a [u8],
        records: &'a [Bytes],
    },
    Publish {
        channel: &'a [u8],
        message: &'a [u8],
    },
    MyId,
    MyShardId,
    Info,
    Nodes,
    Slots,
    Shards,
    Replicas(NodeId),
    /// How many say the server has failed.
    FailureReports(NodeId),
    /// The keys of a slot are to go.
    FlushSlot(Slot),
    Replicate(NodeId),
    SetSlot(Slot, SlotState),
    AskVote {
        epoch: Epoch,
        candidate: NodeId,
        primary: NodeId,
        /// Asked for by hand, while the primary may be well.
        forced: bool,
    },
    Failover(Mode),
    HoldFor(NodeId),
    MigrateSlots(Vec<(NodeId, Slots)>),
    CancelMigrations,
    GetMigrations,
    /// `SYNCSLOTS BEGIN`
    ImportSlots(NodeId, Slots),
    /// `SYNCSLOTS TAKE`
    TakeSlots,
    CountKeys(Slot),
    GetKeys(Slot, usize),
    Meet(IpAddr, u16),
    Forget(NodeId),
    Reset(Reset),
    ChangeSlots(SlotChange, Vec<Slot>),
    FlushSlots,
    SetConfigEpoch(Epoch),
    BumpEpoch,
    SaveConfig,
}

fn node_id(raw: &[u8]) -> Result<NodeId, NotAnId> {
    std::str::from_utf8(raw).map_err(|_| NotAnId)?.parse()
}

/// One that is not even an id is unknown, told of as `why` says.
fn known_id(raw: &[u8], why: &str) -> Result<NodeId, Reply> {
    node_id(raw).map_err(|_| error(format!("{why} {}", String::from_utf8_lossy(raw))))
}

impl<'a> Request<'a> {
    /// Reads `CLUSTER sub args...`, with `sub` in capitals.
    pub(super) fn parse(sub: &str, args: &'a [Bytes]) -> Result<Self, Reply> {
        let change = |change, ranges| Ok(Self::ChangeSlots(change, named_slots(args, ranges)?));

        Ok(match (sub, args) {
            ("GOSSIP", [word, you, records @ ..]) => Self::Gossip {
                meet: word == b"MEET",
                you,
                records,
            },
            ("PUBLISH", [channel, message]) => Self::Publish { channel, message },
            ("MYID", []) => Self::MyId,
            ("MYSHARDID", []) => Self::MyShardId,
            ("INFO", []) => Self::Info,
            ("NODES", []) => Self::Nodes,
            ("SLOTS", []) => Self::Slots,
            ("SHARDS", []) => Self::Shards,
            ("REPLICAS" | "SLAVES", [id]) => {
                Self::Replicas(node_id(id).map_err(|_| error("ERR Unknown node"))?)
            }
            ("SETSLOT", [slot, state, id @ ..]) => {
                let slot = slot_of(slot)?;
                let named = |id| known_id(id, "ERR I don't know about node");
                let state = match (state.to_ascii_uppercase().as_slice(), id) {
                    (b"IMPORTING", [id]) => SlotState::Importing(named(id)?),
                    (b"MIGRATING", [id]) => SlotState::Migrating(named(id)?),
                    (b"NODE", [id]) => SlotState::Node(named(id)?),
                    (b"STABLE", []) => SlotState::Stable,
                    _ => return Err(unknown(sub)),
                };
                Self::SetSlot(slot, state)
            }
            ("REPLICATE", [id]) => Self::Replicate(known_id(id, "ERR Unknown node")?),
            ("FAILOVER", []) => Self::Failover(Mode::Graceful),
            ("FAILOVER", [word]) if word.eq_ignore_ascii_case(b"FORCE") => {
                Self::Failover(Mode::Force)
            }
            ("FAILOVER", [word]) if word.eq_ignore_ascii_case(b"TAKEOVER") => {
                Self::Failover(Mode::Takeover)
            }
            ("FAILOVER", [_]) => return Err(error("ERR syntax error")),
            ("MIGRATESLOTS", [_, ..]) => Self::MigrateSlots(migrations(args)?),
            ("CANCELSLOTMIGRATIONS", []) => Self::CancelMigrations,
            ("GETSLOTMIGRATIONS", []) => Self::GetMigrations,
            ("SYNCSLOTS", [word, source, ranges @ ..])
                if word.eq_ignore_ascii_case(b"BEGIN") && !ranges.is_empty() =>
            {
                let source = known_id(source, "ERR Unknown node")?;
                Self::ImportSlots(source, slot_set(&named_slots(ranges, true)?))
            }
            ("SYNCSLOTS", [word]) if word.eq_ignore_ascii_case(b"TAKE") => Self::TakeSlots,
            ("MFSTART", [id]) => Self::HoldFor(known_id(id, "ERR Unknown node")?),
            ("VOTE-REQUEST", [epoch, candidate, primary, word @ ..]) if word.len() <= 1 => {
                let forced = word.first().is_some_and(|w| w == b"FORCE");
                let id = |raw| node_id(raw).map_err(|_| error("ERR invalid node id"));
                Self::AskVote {
                    epoch: number(epoch).ok_or_else(|| error("ERR invalid epoch"))?,
                    candidate: id(candidate)?,
                    primary: id(primary)?,
                    forced,
                }
            }
            ("COUNTKEYSINSLOT", [slot]) => Self::CountKeys(slot_of(slot)?),
            ("COUNT-FAILURE-REPORTS", [id]) => {
                Self::FailureReports(known_id(id, "ERR Unknown node")?)
            }
            ("FLUSHSLOT", [slot, how @ ..]) => {
                // Both are done at once here.
                let known = |how: &Bytes| {
                    how.eq_ignore_ascii_case(b"ASYNC") || how.eq_ignore_ascii_case(b"SYNC")
                };

                match how {
                    [] => {}
                    [how] if known(how) => {}
                    _ => return Err(error("ERR syntax error")),
                }

                Self::FlushSlot(slot_of(slot)?)
            }
            ("GETKEYSINSLOT", [slot, count]) => {
                let slot = slot_of(slot)?;
                let count =
                    number(count).ok_or_else(|| error("ERR Invalid slot or number of keys"))?;
                Self::GetKeys(slot, count)
            }
            // A third argument is the port of a bus, which there is none of.
            ("MEET", [ip, port] | [ip, port, _]) => {
                let address = std::str::from_utf8(ip)
                    .ok()
                    .and_then(|ip| ip.parse().ok())
                    .zip(number::<u16>(port).filter(|&p| p > 0));
                let Some((ip, port)) = address else {
                    let (ip, port) = (String::from_utf8_lossy(ip), String::from_utf8_lossy(port));
                    let why = format!("ERR Invalid node address specified: {ip}:{port}");
                    return Err(error(why));
                };
                Self::Meet(ip, port)
            }
            ("FORGET", [id]) => Self::Forget(known_id(id, "ERR Unknown node")?),
            ("RESET", []) => Self::Reset(Reset::Soft),
            ("RESET", [word]) if word.eq_ignore_ascii_case(b"SOFT") => Self::Reset(Reset::Soft),
            ("RESET", [word]) if word.eq_ignore_ascii_case(b"HARD") => Self::Reset(Reset::Hard),
            ("RESET", [_]) => return Err(error("ERR syntax error")),
            ("ADDSLOTS", [_, ..]) => return change(SlotChange::Add, false),
            ("ADDSLOTSRANGE", [_, ..]) => return change(SlotChange::Add, true),
            ("DELSLOTS", [_, ..]) => return change(SlotChange::Remove, false),
            ("DELSLOTSRANGE", [_, ..]) => return change(SlotChange::Remove, true),
            ("FLUSHSLOTS", []) => Self::FlushSlots,
            ("SET-CONFIG-EPOCH", [epoch]) => Self::SetConfigEpoch(
                number(epoch).ok_or_else(|| error("ERR Invalid config epoch specified"))?,
            ),
            ("BUMPEPOCH", []) => Self::BumpEpoch,
            ("SAVECONFIG", []) => Self::SaveConfig,
            _ => return Err(unknown(sub)),
        })
    }
}

fn slot_set(slots: &[Slot]) -> Slots {
    let mut set = Slots::default();
    slots.iter().for_each(|&slot| set.set(slot, true));
    set
}

/// `SLOTSRANGE start end [start end ...] NODE id`, once or more.
fn migrations(mut args: &[Bytes]) -> Result<Vec<(NodeId, Slots)>, Reply> {
    let syntax = || error("ERR syntax error");
    let mut groups = Vec::new();

    while let [word, rest @ ..] = args {
        let end = rest.iter().position(|a| a.eq_ignore_ascii_case(b"NODE"));
        let (Some(end), true) = (end, word.eq_ignore_ascii_case(b"SLOTSRANGE")) else {
            return Err(syntax());
        };
        let [_, id, after @ ..] = &rest[end..] else {
            return Err(syntax());
        };

        if end == 0 {
            return Err(syntax());
        }

        let slots = slot_set(&named_slots(&rest[..end], true)?);
        groups.push((known_id(id, "ERR Unknown node")?, slots));
        args = after;
    }

    Ok(groups)
}

fn slot_of(arg: &[u8]) -> Result<Slot, Reply> {
    number::<u16>(arg)
        .filter(|&n| usize::from(n) < SLOTS)
        .map(|n| Slot::wrapping(n.into()))
        .ok_or_else(|| error("ERR Invalid or out of range slot"))
}

/// The slots that `ADDSLOTS` and its kin name, one by one or in ranges.
fn named_slots(args: &[Bytes], ranges: bool) -> Result<Vec<Slot>, Reply> {
    let mut all = Vec::new();

    if !ranges {
        for arg in args {
            all.push(slot_of(arg)?);
        }
    } else {
        let (pairs, []) = args.as_chunks::<2>() else {
            return Err(error("ERR wrong number of arguments"));
        };

        for [first, last] in pairs {
            let (first, last) = (slot_of(first)?, slot_of(last)?);

            if first > last {
                return Err(error(format!(
                    "ERR start slot number {} is greater than end slot number {}",
                    first.get(),
                    last.get()
                )));
            }

            all.extend((first.get()..=last.get()).map(|n| Slot::wrapping(n.into())));
        }
    }

    let mut seen = Slots::default();

    for &slot in &all {
        if seen.has(slot) {
            let why = format!("ERR Slot {} specified multiple times", slot.get());
            return Err(error(why));
        }

        seen.set(slot, true);
    }

    Ok(all)
}
