//! Cluster mode: which commands this server takes, and what it tells of the
//! cluster. What the members are is in `crate::cluster`.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use super::{ClientId, Store};
use crate::cluster::{Member, Slots, View};
use crate::command::table::{self, Command, KeyCmd, PubSubCmd, Spec, TransactionCmd};
use crate::db::{Bytes, DbIndex};
use crate::resp::Reply;
use crate::slot::{SLOTS, Slot};

/// What makes this server one of a cluster.
pub(super) struct Cluster {
    pub view: View,
    /// Where it is kept.
    file: PathBuf,
    /// The view differs from the file.
    dirty: bool,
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

impl Store {
    /// Makes this server, listening at `addr`, one of a cluster, as `file` says if
    /// it is there. `announced` is where clients reach it, if not there.
    pub fn join_cluster(
        &mut self,
        file: PathBuf,
        addr: SocketAddr,
        announced: Option<IpAddr>,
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
        self.cluster = Some(Box::new(Cluster {
            view,
            file,
            dirty: false,
        }));
        Ok(())
    }

    /// Writes the file if the view has changed.
    pub(super) fn save_cluster(&mut self) {
        let Some(cluster) = self.cluster.as_mut().filter(|c| c.dirty) else {
            return;
        };

        match cluster.view.save(&cluster.file) {
            Ok(()) => cluster.dirty = false,
            // Tried again in a moment.
            Err(e) => eprintln!("mq-kv: cannot write {}: {e}", cluster.file.display()),
        }
    }

    /// Why this server, being one of a cluster, does not take a command: its keys
    /// are another's, or it has no meaning here.
    pub(super) fn route(&self, id: ClientId, spec: &Spec, args: &[Bytes]) -> Result<(), Reply> {
        if self.cluster.is_none() {
            return Ok(());
        }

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

        match spec.command {
            // What it runs is what is routed.
            Command::Transaction(TransactionCmd::Exec) => {
                let waiting = self.sessions.get(&id).and_then(|s| s.transaction.as_ref());

                for (spec, args) in waiting.iter().flat_map(|t| &t.queued) {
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

        self.route_keys(&keys)
    }

    fn route_keys(&self, keys: &[&[u8]]) -> Result<(), Reply> {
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

        let Some(owner) = view.owner(slot) else {
            return Err(error("CLUSTERDOWN Hash slot not served"));
        };

        if view.assigned() < SLOTS {
            return Err(error("CLUSTERDOWN The cluster is down"));
        }

        if owner.id != view.me.id {
            let (slot, ip, port) = (slot.get(), &owner.ip, owner.port);
            return Err(error(format!("MOVED {slot} {ip}:{port}")));
        }

        Ok(())
    }

    /// `CLUSTER subcommand ...`
    pub(super) fn cluster_command(&mut self, args: &[Bytes]) -> Reply {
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

        self.in_cluster(&sub, rest)
            .unwrap_or_else(|refused| refused)
    }

    fn in_cluster(&mut self, sub: &str, args: &[Bytes]) -> Result<Reply, Reply> {
        let keys = self.dbs[DbIndex::FIRST].dict.len();
        let offset = self.offset();
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let view = &mut cluster.view;

        let reply = match (sub, args) {
            ("MYID", []) => bulk(&view.me.id),
            ("MYSHARDID", []) => bulk(&view.me.shard),
            ("INFO", []) => bulk(cluster_info(view)),
            ("NODES", []) => bulk(nodes(view)),
            ("SLOTS", []) => slots(view),
            ("SHARDS", []) => shards(view, offset.get()),
            ("REPLICAS" | "SLAVES", [id]) => {
                let known = std::str::from_utf8(id).ok().and_then(|id| view.member(id));
                known.ok_or_else(|| error("ERR Unknown node"))?;
                Reply::Array(Vec::new())
            }
            ("COUNTKEYSINSLOT", [slot]) => {
                let slot = slot_of(slot)?;
                int(self.dbs[DbIndex::FIRST].dict.slot_len(slot))
            }
            ("GETKEYSINSLOT", [slot, count]) => {
                let slot = slot_of(slot)?;
                let count: usize =
                    number(count).ok_or_else(|| error("ERR Invalid slot or number of keys"))?;
                let found = self.dbs[DbIndex::FIRST].dict.slot(slot).take(count);
                Reply::Array(found.map(|(key, _)| Reply::Bulk(key.to_vec())).collect())
            }
            ("ADDSLOTS" | "ADDSLOTSRANGE" | "DELSLOTS" | "DELSLOTSRANGE", [_, ..]) => {
                let slots = named_slots(args, sub.ends_with("RANGE"))?;
                let adding = sub.starts_with("ADD");

                for &slot in &slots {
                    let taken = view.owner(slot).is_some();

                    if adding && taken {
                        let why = format!("ERR Slot {} is already busy", slot.get());
                        return Err(error(why));
                    }

                    if !adding && !taken {
                        let why = format!("ERR Slot {} is already unassigned", slot.get());
                        return Err(error(why));
                    }
                }

                for slot in slots {
                    // One that is another's is only its to give up.
                    view.me.slots.set(slot, adding);
                }

                view.changed();
                cluster.dirty = true;
                Reply::ok()
            }
            ("FLUSHSLOTS", []) => {
                if keys > 0 {
                    return Err(error("ERR DB must be empty to perform CLUSTER FLUSHSLOTS."));
                }

                view.me.slots = Slots::default();
                view.changed();
                cluster.dirty = true;
                Reply::ok()
            }
            ("SET-CONFIG-EPOCH", [epoch]) => {
                let epoch: u64 =
                    number(epoch).ok_or_else(|| error("ERR Invalid config epoch specified"))?;

                if !view.others.is_empty() {
                    return Err(error(
                        "ERR The user can assign a config epoch only when the node does not \
                         know any other node.",
                    ));
                }

                if view.me.epoch != 0 {
                    return Err(error("ERR Node config epoch is already non-zero"));
                }

                view.me.epoch = epoch;
                view.current_epoch = view.current_epoch.max(epoch);
                view.changed();
                cluster.dirty = true;
                Reply::ok()
            }
            ("BUMPEPOCH", []) => {
                // Nothing to do if no other has as high an epoch.
                let epoch = view.me.epoch;

                if epoch > 0 && view.others.values().all(|m| m.epoch < epoch) {
                    Reply::Simple("STILL")
                } else {
                    view.current_epoch += 1;
                    view.me.epoch = view.current_epoch;
                    view.changed();
                    cluster.dirty = true;
                    Reply::Simple("BUMPED")
                }
            }
            ("SAVECONFIG", []) => {
                cluster.dirty = true;
                Reply::ok()
            }
            _ => return Err(unknown(sub)),
        };
        self.save_cluster();
        Ok(reply)
    }

    /// The `Cluster` section of `INFO`.
    pub(super) fn cluster_section(&self) -> String {
        format!("cluster_enabled:{}\r\n", u8::from(self.cluster.is_some()))
    }
}

fn state(view: &View) -> &'static str {
    match view.assigned() == SLOTS {
        true => "ok",
        false => "fail",
    }
}

fn cluster_info(view: &View) -> String {
    let fields = [
        ("cluster_slots_assigned", view.assigned()),
        ("cluster_slots_ok", view.assigned()),
        ("cluster_slots_pfail", 0),
        ("cluster_slots_fail", 0),
        ("cluster_known_nodes", view.members().count()),
        ("cluster_size", view.size()),
        ("cluster_current_epoch", view.current_epoch as usize),
        ("cluster_my_epoch", view.me.epoch as usize),
    ];
    let mut info = format!("cluster_state:{}\r\n", state(view));

    for (name, value) in fields {
        info += &format!("{name}:{value}\r\n");
    }

    info
}

/// One line a member, as Valkey writes them. Nothing listens at a port of its
/// own for the others, so the one after `@` is that of the clients.
fn nodes(view: &View) -> String {
    let line = |m: &Member| {
        let flags = if m.id == view.me.id {
            "myself,master"
        } else {
            "master"
        };
        let mut line = format!(
            "{} {}:{}@{} {flags} - 0 0 {} connected",
            m.id, m.ip, m.port, m.port, m.epoch
        );

        if !m.slots.is_empty() {
            line = line + " " + &m.slots.text(" ");
        }

        line + "\n"
    };
    view.members().map(line).collect()
}

fn slots(view: &View) -> Reply {
    let mut ranges: Vec<(u16, u16, &Member)> = view
        .members()
        .flat_map(|m| m.slots.ranges().into_iter().map(move |(a, b)| (a, b, m)))
        .collect();
    ranges.sort_by_key(|&(first, ..)| first);
    let entry = |(first, last, m): (u16, u16, &Member)| {
        let node = vec![
            bulk(&m.ip),
            int(m.port),
            bulk(&m.id),
            Reply::Map(Vec::new()),
        ];
        Reply::Array(vec![int(first), int(last), Reply::Array(node)])
    };
    Reply::Array(ranges.into_iter().map(entry).collect())
}

fn shards(view: &View, offset: u64) -> Reply {
    let shard = |m: &Member| {
        let ranges = m.slots.ranges().into_iter();
        let ranges = ranges.flat_map(|(a, b)| [int(a), int(b)]).collect();
        let node = Reply::Map(vec![
            bulk("id"),
            bulk(&m.id),
            bulk("port"),
            int(m.port),
            bulk("ip"),
            bulk(&m.ip),
            bulk("endpoint"),
            bulk(&m.ip),
            bulk("role"),
            bulk("master"),
            bulk("replication-offset"),
            int(if m.id == view.me.id { offset } else { 0 }),
            bulk("health"),
            bulk("online"),
        ]);
        Reply::Map(vec![
            bulk("slots"),
            Reply::Array(ranges),
            bulk("nodes"),
            Reply::Array(vec![node]),
            bulk("id"),
            bulk(&m.shard),
        ])
    };
    Reply::Array(view.members().map(shard).collect())
}
