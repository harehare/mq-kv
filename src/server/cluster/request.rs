//! What a `CLUSTER` command asks for, read in full before anything is done.

use super::migration::SlotState;
use super::{error, named_slots, number, slot_of, unknown};
use crate::cluster::{NodeId, NotAnId};
use crate::position::Epoch;
use crate::{db::Bytes, resp::Reply, slot::Slot};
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
    Replicate(NodeId),
    SetSlot(Slot, SlotState),
    AskVote {
        epoch: Epoch,
        candidate: NodeId,
        primary: NodeId,
    },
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
            ("VOTE-REQUEST", [epoch, candidate, primary]) => {
                let id = |raw| node_id(raw).map_err(|_| error("ERR invalid node id"));
                Self::AskVote {
                    epoch: number(epoch).ok_or_else(|| error("ERR invalid epoch"))?,
                    candidate: id(candidate)?,
                    primary: id(primary)?,
                }
            }
            ("COUNTKEYSINSLOT", [slot]) => Self::CountKeys(slot_of(slot)?),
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
