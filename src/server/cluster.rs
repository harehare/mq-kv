//! Cluster mode: which commands this server takes, and what it tells of the
//! cluster. What the members are is in `crate::cluster`.

mod health;
mod migration;
mod request;

use crate::address::Address;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel, sync_channel};
use std::time::{Duration, Instant};

use self::health::Health;
use self::request::{Request, Reset, SlotChange};
use super::{ClientId, Store};
use crate::cluster::{Member, Move, Slots, View};
use crate::command::table::{self, Category, Command, KeyCmd, PubSubCmd, Spec, TransactionCmd};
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

/// What came of asking another member.
enum Answer {
    Gossip {
        from: Address,
        /// The records it sent back, its own first.
        records: Option<Vec<Bytes>>,
    },
    Vote {
        from: String,
        granted: bool,
        epoch: u64,
    },
}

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

/// What makes this server one of a cluster.
pub(super) struct Cluster {
    pub view: View,
    /// Where it is kept.
    file: PathBuf,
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
    banned: HashMap<String, Instant>,
    /// Those being told something right now.
    asking: HashSet<Address>,
    /// When the others were last told; `None` to tell them at once.
    told_at: Option<Instant>,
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
        let notes = records.iter().filter_map(|r| std::str::from_utf8(r).ok());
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

        self.health.hear_from(&sender.id);

        // A replica keeps its primary's moves, to go on with them in its place.
        if self.view.me.primary.as_ref() == Some(&sender.id) {
            let moves = records
                .iter()
                .filter_map(|r| std::str::from_utf8(r).ok()?.strip_prefix("moving"))
                .next_back();

            if let Some(moves) = moves {
                let moves = moves.split_whitespace().filter_map(Move::parse).collect();

                if self.view.moving != moves {
                    self.view.moving = moves;
                    self.dirty = true;
                }
            }
        }

        let id = sender.id.clone();
        notes.for_each(|note| self.health.take_note(&id, note));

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
                .health
                .heard
                .get(id)
                .is_some_and(|at| at.elapsed() < OUT_OF_TOUCH.min(self.timeout))
    }

    /// How often each other member is told what this one knows.
    fn round(&self) -> Duration {
        // Several times within the time a silent member is given.
        ROUND.min(self.timeout / 4)
    }

    fn assess(&mut self) {
        self.health.assess(&self.view, self.timeout);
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
                        free.insert(replication::open(&member, &credentials)?)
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
        timeout: Duration,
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
        self.primary = primary
            .filter(|m| !m.ip.is_empty())
            .map(|m| Address::new(&m.ip, m.port));
        let (answer_to, answers) = channel();
        let mut cluster = Cluster {
            view,
            file,
            dirty: false,
            meeting: HashMap::new(),
            health: Health::default(),
            seen_revision: 0,
            timeout,
            banned: HashMap::new(),
            asking: HashSet::new(),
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
            };
            cluster.asking.remove(&from);

            if let Some(records) = records.filter(|_| !stalled)
                && cluster.hear(&records, &from.host).is_some()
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
        self.elect();
        self.take_role();
        self.redirect_blocked();
        self.save_cluster();
    }

    /// Tells every other member what this one knows, when it is time.
    fn gossip_round(&mut self) {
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
            let known = cluster.view.others.values().filter(|m| !m.ip.is_empty());
            let mut addresses: HashMap<Address, &str> = known
                .map(|m| (Address::new(&m.ip, m.port), "PING"))
                .collect();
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

    /// Passes a published message on to the other members, whose subscribers
    /// are to get it too.
    pub(super) fn spread_message(&mut self, channel: &[u8], message: &[u8]) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let others = cluster.view.others.values().filter(|m| !m.ip.is_empty());
        let others: Vec<Address> = others.map(|m| Address::new(&m.ip, m.port)).collect();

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
    pub(super) fn route(&mut self, id: ClientId, spec: &Spec, args: &[Bytes]) -> Result<(), Reply> {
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
        let copied =
            how == How::Read && client.readonly && view.me.primary.as_ref() == Some(&owner.id);

        if owner.id != view.me.id && !copied {
            let (slot, ip, port) = (slot.get(), &owner.ip, owner.port);
            return Err(error(format!("MOVED {slot} {ip}:{port}")));
        }

        match way {
            Some(Move::To(to)) if matches!(how, How::Read | How::Write) => {
                self.while_migrating(cluster, slot, to, keys)
            }
            _ => Ok(()),
        }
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

        Request::parse(&sub, rest)
            .and_then(|request| self.in_cluster(id, request))
            .unwrap_or_else(|refused| refused)
    }

    /// What another member tells, answered with what this one knows.
    fn gossip(&mut self, id: ClientId, meet: bool, you: &[u8], records: &[Bytes]) -> Reply {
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
        if !meet && !cluster.view.others.contains_key(&sender) {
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

        cluster.assess();
        let Some(cluster) = &self.cluster else {
            return error("ERR This instance has cluster support disabled");
        };
        let records = cluster.records().chain(self.notes(cluster));
        Reply::Array(records.map(Reply::Bulk).collect())
    }

    /// Does what is asked of a server of a cluster.
    fn in_cluster(&mut self, id: ClientId, request: Request) -> Result<Reply, Reply> {
        let keys = self.dbs[DbIndex::FIRST].dict.len();
        let offset = self.offset();
        let Some(cluster) = &mut self.cluster else {
            return Err(error("ERR This instance has cluster support disabled"));
        };
        let view = &mut cluster.view;

        // A replica that is reset drops what it copied.
        let mut flush = false;

        let reply = match request {
            // Answered at once: neither changes anything to save here.
            Request::Gossip { meet, you, records } => {
                return Ok(self.gossip(id, meet, you, records));
            }
            Request::Publish { channel, message } => {
                return Ok(int(self.pubsub.publish(channel, message)));
            }
            Request::AskVote {
                epoch,
                candidate,
                primary,
            } => return Ok(self.cluster_vote(epoch, candidate, primary)),
            Request::MyId => bulk(&view.me.id),
            Request::MyShardId => bulk(&view.me.shard),
            Request::Info => bulk(cluster_info(cluster)),
            Request::Nodes => bulk(nodes(cluster)),
            Request::Meet(ip, port) => {
                cluster
                    .meeting
                    .insert(Address::new(ip.to_string(), port), Instant::now());
                Reply::ok()
            }
            Request::Forget(id) => {
                if id == view.me.id {
                    return Err(error("ERR I tried hard but I can't forget myself..."));
                }

                if view.me.primary.as_ref() == Some(&id) {
                    return Err(error("ERR Can't forget my master!"));
                }

                if view.others.remove(&id).is_none() {
                    return Err(error(format!("ERR Unknown node {id}")));
                }

                view.settle();
                cluster.banned.insert(id, Instant::now() + BAN);
                cluster.dirty = true;
                Reply::ok()
            }
            Request::Reset(reset) => {
                if keys > 0 && view.me.primary.is_none() {
                    return Err(error(
                        "ERR CLUSTER RESET can't be called with master nodes containing keys",
                    ));
                }

                flush = view.me.primary.take().is_some();
                (view.copied, view.voted) = (None, 0);

                if flush {
                    view.me.shard = crate::cluster::new_id();
                }

                view.others.clear();
                view.moving.clear();
                view.me.slots = Slots::default();

                if reset == Reset::Hard {
                    view.me.id = crate::cluster::new_id();
                    view.me.shard = crate::cluster::new_id();
                    (view.me.epoch, view.current_epoch) = (0, 0);
                }

                view.changed();
                cluster.meeting.clear();
                cluster.health = Health::default();
                cluster.dirty = true;
                Reply::ok()
            }
            Request::Slots => slots(cluster),
            Request::Shards => shards(cluster, offset.get()),
            Request::Replicas(id) => {
                let known = std::str::from_utf8(id).ok().and_then(|id| view.member(id));
                let known = known.ok_or_else(|| error("ERR Unknown node"))?;

                if known.primary.is_some() {
                    return Err(error("ERR The specified node is not a master"));
                }

                let replicas: Vec<String> =
                    view.replicas(&known.id).map(|m| m.id.clone()).collect();
                let line = |id: &String| {
                    let member = cluster.view.member(id)?;
                    Some(bulk(node_line(cluster, member).trim_end()))
                };
                Reply::Array(replicas.iter().filter_map(line).collect())
            }
            Request::Replicate(id) => {
                if id == view.me.id {
                    return Err(error("ERR Can't replicate myself"));
                }

                let Some(primary) = view.others.get(&id) else {
                    return Err(error(format!("ERR Unknown node {id}")));
                };

                if primary.primary.is_some() {
                    return Err(error("ERR I can only replicate a master, not a replica."));
                }

                // What it holds would be dropped for the other's data.
                if view.me.primary.is_none() && (keys > 0 || !view.served(&view.me.id).is_empty()) {
                    return Err(error(
                        "ERR To set a master the node must be empty and without assigned slots.",
                    ));
                }

                view.me.shard = primary.shard.clone();
                view.me.primary = Some(id);
                view.me.slots = Slots::default();
                view.changed();
                cluster.dirty = true;
                // Told at once: the others are to know of the replica.
                cluster.told_at = None;
                Reply::ok()
            }
            Request::CountKeys(slot) => int(self.dbs[DbIndex::FIRST].dict.slot_len(slot)),
            Request::GetKeys(slot, count) => {
                let found = self.dbs[DbIndex::FIRST].dict.slot(slot).take(count);
                Reply::Array(found.map(|(key, _)| Reply::Bulk(key.to_vec())).collect())
            }
            Request::ChangeSlots(change, slots) => {
                let adding = change == SlotChange::Add;

                if adding && view.me.primary.is_some() {
                    return Err(error("ERR A replica serves no slots of its own"));
                }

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
            Request::FlushSlots => {
                if keys > 0 {
                    return Err(error("ERR DB must be empty to perform CLUSTER FLUSHSLOTS."));
                }

                view.me.slots = Slots::default();
                view.changed();
                cluster.dirty = true;
                Reply::ok()
            }
            Request::SetConfigEpoch(epoch) => {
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
            Request::BumpEpoch => {
                // Nothing to do if no other has as high an epoch.
                let epoch = view.me.epoch;

                if epoch > 0 && view.others.values().all(|m| m.epoch < epoch) {
                    Reply::Simple("STILL")
                } else {
                    view.take_new_epoch();
                    view.changed();
                    cluster.dirty = true;
                    Reply::Simple("BUMPED")
                }
            }
            Request::SetSlot(slot, state) => {
                if self.set_slot(slot, state)? {
                    self.save_cluster();
                }

                self.redirect_blocked();
                return Ok(Reply::ok());
            }
            Request::SaveConfig => {
                cluster.dirty = true;
                Reply::ok()
            }
        };
        cluster.assess();
        self.save_cluster();
        self.take_role();

        if flush && let Some(spec) = table::lookup(b"FLUSHALL") {
            self.run_on_data(DbIndex::FIRST, spec, &[b"FLUSHALL".to_vec()]);
        }

        Ok(reply)
    }

    /// The `Cluster` section of `INFO`.
    pub(super) fn cluster_section(&self) -> String {
        format!("cluster_enabled:{}\r\n", u8::from(self.cluster.is_some()))
    }
}

fn cluster_info(cluster: &Cluster) -> String {
    let view = &cluster.view;
    let health = &cluster.health;
    let slots_of = |failed: bool| {
        view.voters()
            .filter(|id| health.failed.contains(*id) == failed)
            .map(|id| view.served(id).len())
            .sum::<usize>()
    };
    let suspected = view
        .voters()
        .filter(|id| !health.failed.contains(*id) && health.suspects(id, cluster.timeout))
        .map(|id| view.served(id).len())
        .sum::<usize>();
    let epoch = |m: &Member| {
        let primary = m.primary.as_ref().and_then(|id| view.member(id));
        primary.unwrap_or(m).epoch
    };
    let fields = [
        ("cluster_slots_assigned", view.assigned() as u64),
        ("cluster_slots_ok", slots_of(false) as u64),
        ("cluster_slots_pfail", suspected as u64),
        ("cluster_slots_fail", slots_of(true) as u64),
        ("cluster_known_nodes", view.members().count() as u64),
        ("cluster_size", view.size() as u64),
        ("cluster_current_epoch", view.current_epoch),
        ("cluster_my_epoch", epoch(&view.me)),
    ];
    let state = if health.down { "fail" } else { "ok" };
    let mut info = format!("cluster_state:{state}\r\n");

    for (name, value) in fields {
        info += &format!("{name}:{value}\r\n");
    }

    info
}

/// One member as Valkey writes it. Nothing listens at a port of its own for the
/// others, so the one after `@` is that of the clients.
fn node_line(cluster: &Cluster, m: &Member) -> String {
    let view = &cluster.view;
    let primary = m.primary.as_ref().and_then(|id| view.member(id));
    let mut flags = Vec::new();

    if m.id == view.me.id {
        flags.push("myself");
    }

    flags.push(if m.primary.is_some() {
        "slave"
    } else {
        "master"
    });

    if cluster.health.failed.contains(&m.id) {
        flags.push("fail");
    } else if cluster.health.suspects(&m.id, cluster.timeout) {
        flags.push("fail?");
    }

    let link = if cluster.connected(&m.id) {
        "connected"
    } else {
        "disconnected"
    };
    let mut line = format!(
        "{} {}:{}@{} {} {} 0 0 {} {link}",
        m.id,
        m.ip,
        m.port,
        m.port,
        flags.join(","),
        m.primary.as_deref().unwrap_or("-"),
        primary.unwrap_or(m).epoch
    );
    let served = view.served(&m.id);

    if !served.is_empty() {
        line = line + " " + &served.text(" ");
    }

    if m.id == view.me.id && m.primary.is_none() {
        for (slot, way) in &view.moving {
            let slot = slot.get();
            line += &match way {
                Move::To(id) => format!(" [{slot}->-{id}]"),
                Move::From(id) => format!(" [{slot}-<-{id}]"),
            };
        }
    }

    line + "\n"
}

fn nodes(cluster: &Cluster) -> String {
    let members = cluster.view.members();
    members.map(|m| node_line(cluster, m)).collect()
}

fn slots(cluster: &Cluster) -> Reply {
    let view = &cluster.view;
    let node = |m: &Member| {
        Reply::Array(vec![
            bulk(&m.ip),
            int(m.port),
            bulk(&m.id),
            Reply::Map(Vec::new()),
        ])
    };
    let mut ranges: Vec<(u16, u16, &Member)> = view
        .members()
        .flat_map(|m| {
            let served = view.served(&m.id).ranges().into_iter();
            served.map(move |(a, b)| (a, b, m))
        })
        .collect();
    ranges.sort_by_key(|&(first, ..)| first);
    let entry = |(first, last, primary): (u16, u16, &Member)| {
        let replicas = view
            .replicas(&primary.id)
            .filter(|m| !cluster.health.failed.contains(&m.id));
        let mut entry = vec![int(first), int(last), node(primary)];
        entry.extend(replicas.map(node));
        Reply::Array(entry)
    };
    Reply::Array(ranges.into_iter().map(entry).collect())
}

fn shards(cluster: &Cluster, offset: u64) -> Reply {
    let view = &cluster.view;
    let node = |m: &Member| {
        let theirs = cluster.health.offsets.get(&m.id).copied().unwrap_or(0);
        let health = if cluster.health.failed.contains(&m.id) {
            "fail"
        } else {
            "online"
        };
        Reply::Map(vec![
            bulk("id"),
            bulk(&m.id),
            bulk("port"),
            int(m.port),
            bulk("ip"),
            bulk(&m.ip),
            bulk("endpoint"),
            bulk(&m.ip),
            bulk("role"),
            bulk(if m.primary.is_some() {
                "replica"
            } else {
                "master"
            }),
            bulk("replication-offset"),
            int(if m.id == view.me.id { offset } else { theirs }),
            bulk("health"),
            bulk(health),
        ])
    };
    let mut shards: BTreeMap<&str, Vec<&Member>> = BTreeMap::new();

    for member in view.members() {
        shards.entry(&member.shard).or_default().push(member);
    }

    let shard = |(id, members): (&str, Vec<&Member>)| {
        let ranges = members.iter().flat_map(|m| view.served(&m.id).ranges());
        let ranges = ranges.flat_map(|(a, b)| [int(a), int(b)]).collect();
        Reply::Map(vec![
            bulk("slots"),
            Reply::Array(ranges),
            bulk("nodes"),
            Reply::Array(members.into_iter().map(node).collect()),
            bulk("id"),
            bulk(id),
        ])
    };
    Reply::Array(shards.into_iter().map(shard).collect())
}
