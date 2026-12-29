//! Which commands this server takes in cluster mode, and where the others are
//! sent.

use super::error;
use crate::cluster::Move;
use crate::command::table::{self, Category, Command, KeyCmd, PubSubCmd, Spec, TransactionCmd};
use crate::db::{Bytes, DbIndex};
use crate::resp::Reply;
use crate::server::{ClientId, Store};
use crate::slot::Slot;

/// What a client has said that bears on where its commands go.
#[derive(Clone, Copy)]
struct Client {
    /// By `READONLY`.
    readonly: bool,
    /// By `ASKING`.
    asking: bool,
}

/// What a command does with its keys, as far as routing goes.
#[derive(Clone, Copy, PartialEq)]
enum How {
    Read,
    Write,
    /// `MIGRATE`, which runs wherever the keys may be.
    Here,
    /// Channels, which are no keys that could have moved.
    ByOwner,
}

impl Store {
    /// Why this server, being one of a cluster, does not take a command: its keys
    /// are another's, or it has no meaning here.
    pub(in crate::server) fn route(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
    ) -> Result<(), Reply> {
        if self.cluster.is_none() {
            return Ok(());
        }

        let Some(session) = self.sessions.get_mut(&id) else {
            return Ok(());
        };
        let client = Client {
            readonly: session.readonly,
            asking: session.asking,
        };

        // `ASKING` is for the next command, or the transaction it begins.
        let spent = match spec.command {
            Command::Transaction(TransactionCmd::Exec | TransactionCmd::Discard) => true,
            Command::Transaction(TransactionCmd::Multi) => false,
            Command::Connection(table::ConnectionCmd::Asking) => false,
            _ => session.transaction.is_none(),
        };
        session.asking &= !spent;

        let denied = |what: &str| Err(error(format!("ERR {what} is not allowed in cluster mode")));
        let database = |arg: Option<&Bytes>| arg.and_then(|a| DbIndex::parse(a));
        let elsewhere = |arg: Option<&Bytes>| database(arg).is_some_and(|db| db != DbIndex::FIRST);
        let out_of_range = || Err(error("ERR DB index is out of range"));

        match spec.command {
            Command::Connection(table::ConnectionCmd::Select) if elsewhere(args.get(1)) => {
                return out_of_range();
            }
            Command::Keys(KeyCmd::Move) if elsewhere(args.get(2)) => return out_of_range(),
            Command::Keys(KeyCmd::Copy) => {
                let named = args
                    .windows(2)
                    .any(|pair| pair[0].eq_ignore_ascii_case(b"DB") && elsewhere(Some(&pair[1])));

                if named {
                    return out_of_range();
                }
            }
            Command::Keys(KeyCmd::Swapdb) => return denied("SWAPDB"),
            // They would reach keys that are not named, wherever those are.
            Command::Sort(_) => {
                for pair in args.windows(2) {
                    let reaches = pair[1].contains(&b'*');

                    for word in ["BY", "GET"] {
                        if reaches && pair[0].eq_ignore_ascii_case(word.as_bytes()) {
                            return denied(&format!("{word} option of SORT"));
                        }
                    }
                }
            }
            _ => {}
        }

        let mut keys: Vec<&[u8]> = Vec::new();
        let mut reads = spec.category == Category::Read;

        match spec.command {
            // What it runs is what is routed.
            Command::Transaction(TransactionCmd::Exec) => {
                let waiting = self.sessions.get(&id).and_then(|s| s.transaction.as_ref());

                reads = true;

                for (spec, args) in waiting.iter().flat_map(|t| &t.queued) {
                    reads &= spec.category != Category::Write;
                    keys.extend(spec.keys(args));
                }
            }
            // Messages of a shard live in slots as keys do.
            Command::PubSub(PubSubCmd::Ssubscribe) => {
                keys.extend(args.iter().skip(1).map(Vec::as_slice));
            }
            Command::PubSub(PubSubCmd::Spublish) => {
                keys.extend(args.get(1).map(Vec::as_slice));
            }
            _ => keys.extend(spec.keys(args)),
        }

        // What sends slots here is taken before they are this server's.
        let sends = |key: &&[u8]| {
            let cluster = self.cluster.as_ref();
            cluster.is_some_and(|c| c.transfers.sends(id, Slot::of(key)))
        };

        if !keys.is_empty() && keys.iter().all(sends) {
            return Ok(());
        }

        let how = match spec.command {
            // They go where they are, moving or not.
            Command::Keys(KeyCmd::Migrate) => How::Here,
            Command::PubSub(_) => How::ByOwner,
            _ if reads => How::Read,
            _ => How::Write,
        };
        self.route_keys(&keys, client, how)
    }

    fn route_keys(&self, keys: &[&[u8]], client: Client, how: How) -> Result<(), Reply> {
        let (Some(cluster), Some((first, rest))) = (&self.cluster, keys.split_first()) else {
            return Ok(());
        };
        let view = &cluster.view;
        let slot = Slot::of(first);

        if rest.iter().any(|key| Slot::of(key) != slot) {
            return Err(error(
                "CROSSSLOT Keys in request don't hash to the same slot",
            ));
        }

        let owner = view.owner(slot);
        let way = view.moving.get(&slot);
        // What another is giving away is taken from those it sends here.
        let importing = matches!(way, Some(Move::From(_))) && (client.asking || how == How::Here);

        if owner.is_none() && !importing {
            return Err(error("CLUSTERDOWN Hash slot not served"));
        }

        let stale = cluster.health.stale_at;

        if cluster.health.down || stale.is_some_and(|at| self.clock.reached(at)) {
            return Err(error("CLUSTERDOWN The cluster is down"));
        }

        if importing {
            return match how {
                How::Here => Ok(()),
                _ => self.while_importing(keys),
            };
        }

        let Some(owner) = owner else {
            return Ok(());
        };
        // A replica reads for a client that knows it may be behind.
        let copied = how == How::Read && client.readonly && view.me.primary == Some(owner.id);

        if owner.id != view.me.id && !copied {
            let (slot, ip, port) = (slot.get(), &owner.ip, owner.port);
            return Err(error(format!("MOVED {slot} {ip}:{port}")));
        }

        match way {
            Some(&Move::To(to)) if matches!(how, How::Read | How::Write) => {
                self.while_migrating(cluster, slot, to, keys)
            }
            _ => Ok(()),
        }
    }
}
