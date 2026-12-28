//! Cluster mode: which commands this server takes, and what it tells of the
//! cluster. What the members are is in `crate::cluster`.

use std::collections::{HashMap, HashSet};
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel, sync_channel};
use std::time::{Duration, Instant};

use super::{ClientId, Store};
use crate::cluster::{Member, Slots, View};
use crate::command::table::{self, Command, KeyCmd, PubSubCmd, Spec, TransactionCmd};
use crate::db::{Bytes, DbIndex};
use crate::replication::{self, Credentials};
use crate::resp::{self, Reply};
use crate::slot::{SLOTS, Slot};

/// How often each other member is told what this one knows.
const ROUND: Duration = Duration::from_millis(500);
/// Silent for longer than this, a member counts as out of touch.
const OUT_OF_TOUCH: Duration = Duration::from_secs(5);
/// How long `FORGET` keeps a member from being learned of again.
const BAN: Duration = Duration::from_secs(60);
/// Messages waiting to be passed on to the others.
const MESSAGES: usize = 10_000;

/// Where a member is reached.
type Address = (String, u16);

/// What came of telling one member.
struct Answer {
    from: Address,
    /// The records it sent back, its own first.
    records: Option<Vec<Bytes>>,
}

/// What makes this server one of a cluster.
pub(super) struct Cluster {
    pub view: View,
    /// Where it is kept.
    file: PathBuf,
    /// The view differs from the file.
    dirty: bool,
    /// Told to meet and not heard from yet, and since when.
    meeting: HashMap<Address, Instant>,
    /// When each member was last heard from, by id.
    heard: HashMap<String, Instant>,
    /// Members that `FORGET` named, and until when.
    banned: HashMap<String, Instant>,
    /// Those being told something right now.
    asking: HashSet<Address>,
    told_at: Instant,
    answers: Receiver<Answer>,
    answer_to: Sender<Answer>,
    /// To the thread that passes published messages on; made when first needed.
    messages: Option<SyncSender<(Vec<Address>, Vec<u8>)>>,
}

impl Cluster {
    /// What this server says of itself and those it knows.
    fn records(&self) -> impl Iterator<Item = Bytes> {
        self.view.members().map(|m| m.record().into_bytes())
    }

    /// Takes in a member's own record and what it passes on. `from` is the
    /// address it was heard at.
    fn hear(&mut self, records: &[Bytes], from: &str) -> Option<()> {
        let parse = |r: &Bytes| Member::parse(std::str::from_utf8(r).ok()?);
        let (sender, passed_on) = records.split_first()?;
        let mut sender = parse(sender)?;

        if sender.ip.is_empty() {
            sender.ip = from.to_string();
        }

        let now = Instant::now();
        self.banned.retain(|_, until| *until > now);

        if self.banned.contains_key(&sender.id) {
            return None;
        }

        self.heard.insert(sender.id.clone(), now);

        for member in std::iter::once(sender).chain(passed_on.iter().filter_map(parse)) {
            if !self.banned.contains_key(&member.id) {
                self.dirty |= self.view.learn(member);
            }
        }

        Some(())
    }

    fn connected(&self, id: &str) -> bool {
        id == self.view.me.id
            || self
                .heard
                .get(id)
                .is_some_and(|at| at.elapsed() < OUT_OF_TOUCH)
    }
}

/// Writes messages to the other members over connections it keeps.
fn pass_on(messages: Receiver<(Vec<Address>, Vec<u8>)>, credentials: Credentials) {
    let mut links: HashMap<Address, Box<dyn replication::Stream>> = HashMap::new();

    while let Ok(first) = messages.recv() {
        // All that have gathered go out together.
        let mut outgoing: HashMap<Address, (Vec<u8>, usize)> = HashMap::new();

        for (members, message) in std::iter::once(first).chain(messages.try_iter().take(1000)) {
            for member in members {
                let (bytes, count) = outgoing.entry(member).or_default();
                bytes.extend_from_slice(&message);
                *count += 1;
            }
        }

        for (member, (bytes, count)) in outgoing {
            let sent = (|| -> io::Result<()> {
                let link = match links.entry(member.clone()) {
                    std::collections::hash_map::Entry::Occupied(link) => link.into_mut(),
                    std::collections::hash_map::Entry::Vacant(free) => {
                        free.insert(replication::open(&member.0, member.1, &credentials)?)
                    }
                };
                link.write_all(&bytes)?;
                link.flush()?;
                // One line answers each.
                let (mut lines, mut chunk) = (0, [0; 4096]);

                while lines < count {
                    let n = link.read(&mut chunk)?;

                    if n == 0 {
                        return Err(io::ErrorKind::UnexpectedEof.into());
                    }

                    lines += chunk[..n].iter().filter(|&&b| b == b'\n').count();
                }

                Ok(())
            })();

            // Messages are not kept for a member that cannot be reached.
            if sent.is_err() {
                links.remove(&member);
            }
        }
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
        let (answer_to, answers) = channel();
        self.cluster = Some(Box::new(Cluster {
            view,
            file,
            dirty: false,
            meeting: HashMap::new(),
            heard: HashMap::new(),
            banned: HashMap::new(),
            asking: HashSet::new(),
            told_at: Instant::now(),
            answers,
            answer_to,
            messages: None,
        }));
        Ok(())
    }

    /// Periodic work: takes in what the others answered, tells them what this
    /// server knows when it is time, and saves what changed.
    pub(super) fn tend_cluster(&mut self) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };

        while let Ok(Answer { from, records }) = cluster.answers.try_recv() {
            cluster.asking.remove(&from);

            if let Some(records) = records
                && cluster.hear(&records, &from.0).is_some()
            {
                cluster.meeting.remove(&from);
            }
        }

        cluster
            .meeting
            .retain(|_, since| since.elapsed() < OUT_OF_TOUCH * 3);

        if cluster.told_at.elapsed() >= ROUND {
            cluster.told_at = Instant::now();
            let known = cluster.view.others.values().filter(|m| !m.ip.is_empty());
            let mut addresses: HashMap<Address, &str> =
                known.map(|m| ((m.ip.clone(), m.port), "PING")).collect();
            addresses.extend(cluster.meeting.keys().map(|a| (a.clone(), "MEET")));
            let records: Vec<Bytes> = cluster.records().collect();

            for (address, word) in addresses {
                if !cluster.asking.insert(address.clone()) {
                    continue;
                }

                // The other learns from this where it is itself.
                let head = [b"CLUSTER".as_slice(), b"GOSSIP", word.as_bytes()];
                let mut question: Vec<Bytes> = head.map(<[u8]>::to_vec).to_vec();
                question.push(address.0.clone().into_bytes());
                question.extend_from_slice(&records);
                let credentials = self.config.primary.clone();
                let answer_to = cluster.answer_to.clone();

                std::thread::spawn(move || {
                    let (host, port) = &address;
                    let records = replication::ask(host, *port, &credentials, &question).ok();
                    let _ = answer_to.send(Answer {
                        from: address,
                        records,
                    });
                });
            }
        }

        self.save_cluster();
    }

    /// Passes a published message on to the other members, whose subscribers
    /// are to get it too.
    pub(super) fn spread_message(&mut self, channel: &[u8], message: &[u8]) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let others = cluster.view.others.values().filter(|m| !m.ip.is_empty());
        let others: Vec<Address> = others.map(|m| (m.ip.clone(), m.port)).collect();

        if others.is_empty() {
            return;
        }

        let messages = cluster.messages.get_or_insert_with(|| {
            let (send, receive) = sync_channel(MESSAGES);
            let credentials = self.config.primary.clone();
            std::thread::spawn(move || pass_on(receive, credentials));
            send
        });
        let command = [b"CLUSTER".as_slice(), b"PUBLISH", channel, message];
        let mut out = Vec::new();
        resp::encode_command(&command.map(<[u8]>::to_vec), &mut out);
        // Dropped if the others are too far behind, rather than kept for ever.
        let _ = messages.try_send((others, out));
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

    /// `CLUSTER subcommand ...` of `id`.
    pub(super) fn cluster_command(&mut self, id: ClientId, args: &[Bytes]) -> Reply {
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

        match (sub.as_str(), rest) {
            ("GOSSIP", [word, you, records @ ..]) => self.gossip(id, word, you, records),
            ("PUBLISH", [channel, message]) => {
                let reached = self.pubsub.publish(channel, message);
                int(reached)
            }
            _ => self
                .in_cluster(&sub, rest)
                .unwrap_or_else(|refused| refused),
        }
    }

    /// What another member tells, answered with what this one knows.
    fn gossip(&mut self, id: ClientId, word: &[u8], you: &[u8], records: &[Bytes]) -> Reply {
        let seen = self.sessions.get(&id).map(|s| s.addr.as_str());
        let from = seen
            .and_then(|addr| addr.parse::<SocketAddr>().ok())
            .map_or_else(String::new, |addr| addr.ip().to_string());
        let Some(cluster) = &mut self.cluster else {
            return error("ERR This instance has cluster support disabled");
        };
        let sender = records.first().and_then(|r| {
            let record = std::str::from_utf8(r).ok()?;
            Member::parse(record).map(|m| m.id)
        });
        let Some(sender) = sender else {
            return error("ERR invalid cluster records");
        };

        // Strangers are only heard when they were told to meet this one.
        if word != b"MEET" && !cluster.view.others.contains_key(&sender) {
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

        if cluster.hear(records, &from).is_none() {
            return error("ERR forgotten node");
        }

        Reply::Array(cluster.records().map(Reply::Bulk).collect())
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
            ("NODES", []) => bulk(nodes(cluster)),
            ("MEET", [ip, port] | [ip, port, _]) => {
                let address = std::str::from_utf8(ip)
                    .ok()
                    .and_then(|ip| ip.parse::<IpAddr>().ok())
                    .zip(number::<u16>(port).filter(|&p| p > 0));
                let Some((ip, port)) = address else {
                    let (ip, port) = (String::from_utf8_lossy(ip), String::from_utf8_lossy(port));
                    let why = format!("ERR Invalid node address specified: {ip}:{port}");
                    return Err(error(why));
                };
                cluster
                    .meeting
                    .insert((ip.to_string(), port), Instant::now());
                Reply::ok()
            }
            ("FORGET", [id]) => {
                let id = String::from_utf8_lossy(id).into_owned();

                if id == view.me.id {
                    return Err(error("ERR I tried hard but I can't forget myself..."));
                }

                if view.others.remove(&id).is_none() {
                    return Err(error(format!("ERR Unknown node {id}")));
                }

                view.settle();
                cluster.banned.insert(id, Instant::now() + BAN);
                cluster.dirty = true;
                Reply::ok()
            }
            ("RESET", [] | [_]) => {
                let hard = match args {
                    [] => false,
                    [word] if word.eq_ignore_ascii_case(b"SOFT") => false,
                    [word] if word.eq_ignore_ascii_case(b"HARD") => true,
                    _ => return Err(error("ERR syntax error")),
                };

                if keys > 0 {
                    return Err(error(
                        "ERR CLUSTER RESET can't be called with master nodes containing keys",
                    ));
                }

                view.others.clear();
                view.me.slots = Slots::default();

                if hard {
                    view.me.id = crate::cluster::new_id();
                    view.me.shard = crate::cluster::new_id();
                    (view.me.epoch, view.current_epoch) = (0, 0);
                }

                view.changed();
                cluster.meeting.clear();
                cluster.heard.clear();
                cluster.dirty = true;
                Reply::ok()
            }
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
fn nodes(cluster: &Cluster) -> String {
    let view = &cluster.view;
    let line = |m: &Member| {
        let flags = if m.id == view.me.id {
            "myself,master"
        } else {
            "master"
        };
        let link = if cluster.connected(&m.id) {
            "connected"
        } else {
            "disconnected"
        };
        let mut line = format!(
            "{} {}:{}@{} {flags} - 0 0 {} {link}",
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
