//! What a server of a cluster knows of its members and the slots each serves,
//! and the file it is kept in. Sockets and commands are not dealt with here.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::io::{self, Write};
use std::path::Path;

use crate::slot::{SLOTS, Slot};

/// A set of slots.
#[derive(Clone, PartialEq, Eq)]
pub struct Slots(Box<[u64; SLOTS / 64]>);

impl Default for Slots {
    fn default() -> Self {
        Self(Box::new([0; SLOTS / 64]))
    }
}

impl std::fmt::Debug for Slots {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Slots({})", self.text(","))
    }
}

impl Slots {
    /// Whether `slot` is in it.
    pub fn has(&self, slot: Slot) -> bool {
        self.0[slot.index() / 64] & (1 << (slot.index() % 64)) != 0
    }

    /// Puts `slot` in, or takes it out.
    pub fn set(&mut self, slot: Slot, there: bool) {
        let (word, bit) = (slot.index() / 64, 1 << (slot.index() % 64));

        if there {
            self.0[word] |= bit;
        } else {
            self.0[word] &= !bit;
        }
    }

    /// How many there are.
    pub fn len(&self) -> usize {
        self.0.iter().map(|word| word.count_ones() as usize).sum()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|&word| word == 0)
    }

    /// Its slots, lowest first.
    pub fn iter(&self) -> impl Iterator<Item = Slot> {
        (0..SLOTS as u64)
            .map(Slot::wrapping)
            .filter(|&slot| self.has(slot))
    }

    /// The runs of neighbours, each by its first and last.
    pub fn ranges(&self) -> Vec<(u16, u16)> {
        let mut ranges: Vec<(u16, u16)> = Vec::new();

        for slot in self.iter().map(Slot::get) {
            match ranges.last_mut() {
                Some((_, last)) if *last + 1 == slot => *last = slot,
                _ => ranges.push((slot, slot)),
            }
        }

        ranges
    }

    /// As `CLUSTER NODES` writes them: `0-5460` and `7000`, with `between`.
    pub fn text(&self, between: &str) -> String {
        let ranges: Vec<String> = self
            .ranges()
            .into_iter()
            .map(|(first, last)| match first == last {
                true => first.to_string(),
                false => format!("{first}-{last}"),
            })
            .collect();
        ranges.join(between)
    }

    /// Reads one `0-5460` or `7000`.
    fn add_range(&mut self, text: &str) -> Option<()> {
        let (first, last) = text.split_once('-').unwrap_or((text, text));
        let (first, last): (u16, u16) = (first.parse().ok()?, last.parse().ok()?);

        if first > last || usize::from(last) >= SLOTS {
            return None;
        }

        for slot in first..=last {
            self.set(Slot::wrapping(slot.into()), true);
        }

        Some(())
    }
}

/// One server of the cluster.
#[derive(Debug, Clone, PartialEq)]
pub struct Member {
    /// Forty hex digits, its own for as long as it keeps its file.
    pub id: String,
    /// Where clients reach it; empty while nobody has said.
    pub ip: String,
    /// Its port.
    pub port: u16,
    /// Of two that claim a slot, the one with the higher epoch has it.
    pub epoch: u64,
    /// Goes up with every change it makes to what is here.
    pub version: u64,
    /// Forty hex digits for it and its replicas.
    pub shard: String,
    /// The slots it claims.
    pub slots: Slots,
    /// The id of the server it copies, if it is a replica.
    pub primary: Option<String>,
}

impl Member {
    /// `id ip port epoch version shard slots [primary]`, a `-` for no address or
    /// slots.
    pub fn record(&self) -> String {
        let or_dash = |s: String| if s.is_empty() { "-".into() } else { s };
        let primary = self.primary.as_ref().map(|id| format!(" {id}"));
        format!(
            "{} {} {} {} {} {} {}{}",
            self.id,
            or_dash(self.ip.clone()),
            self.port,
            self.epoch,
            self.version,
            self.shard,
            or_dash(self.slots.text(",")),
            primary.unwrap_or_default()
        )
    }

    /// Reads what `record` wrote.
    pub fn parse(record: &str) -> Option<Self> {
        let mut words = record.split(' ');
        let mut next = || words.next();
        let hex = |s: &str| s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit());
        let id = next().filter(|s| hex(s))?.to_string();
        let ip = next()?;
        let ip = if ip == "-" { "" } else { ip }.to_string();
        let port = next()?.parse().ok()?;
        let epoch = next()?.parse().ok()?;
        let version = next()?.parse().ok()?;
        let shard = next().filter(|s| hex(s))?.to_string();
        let mut slots = Slots::default();

        match next()? {
            "-" => {}
            ranges => {
                for range in ranges.split(',') {
                    slots.add_range(range)?;
                }
            }
        }

        let primary = match next() {
            Some(primary) => Some(Some(primary).filter(|s| hex(s))?.to_string()),
            None => None,
        };

        next().is_none().then_some(Self {
            id,
            ip,
            port,
            epoch,
            version,
            shard,
            slots,
            primary,
        })
    }
}

/// Forty hex digits that no other server is likely to draw.
pub fn new_id() -> String {
    let mut id = String::new();

    while id.len() < 40 {
        // Each state is keyed apart from the system's randomness.
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_usize(id.len());
        let _ = write!(id, "{:016x}", hasher.finish());
    }

    id.truncate(40);
    id
}

/// A slot on its way, as the primary that serves it or will sees it.
#[derive(Debug, Clone, PartialEq)]
pub enum Move {
    /// To the server of this id.
    To(String),
    /// From the server of this id.
    From(String),
}

impl Move {
    /// `slot>id` or `slot<id`.
    pub fn text(&self, slot: Slot) -> String {
        match self {
            Self::To(id) => format!("{}>{id}", slot.get()),
            Self::From(id) => format!("{}<{id}", slot.get()),
        }
    }

    /// Reads what `text` wrote.
    pub fn parse(text: &str) -> Option<(Slot, Self)> {
        let at = text.find(['<', '>'])?;
        let (slot, rest) = text.split_at(at);
        let slot: u16 = slot.parse().ok().filter(|&n| usize::from(n) < SLOTS)?;
        let (way, id) = rest.split_at(1);

        if id.len() != 40 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }

        let id = id.to_string();
        let way = if way == ">" {
            Self::To(id)
        } else {
            Self::From(id)
        };
        Some((Slot::wrapping(slot.into()), way))
    }
}

/// The cluster as this server sees it.
pub struct View {
    /// This server.
    pub me: Member,
    /// The others, by their ids.
    pub others: BTreeMap<String, Member>,
    /// The highest epoch seen.
    pub current_epoch: u64,
    /// Who serves each slot: a place in `serving`, or `NOBODY`.
    owners: Vec<u16>,
    /// The ids that `owners` points into.
    serving: Vec<String>,
    /// Slots that someone serves.
    assigned: usize,
    /// What each member serves of what it claims.
    served: BTreeMap<String, Slots>,
    /// The last epoch this server gave its vote in.
    pub voted: u64,
    /// The shard whose data this server has a whole copy of, as a replica.
    pub copied: Option<String>,
    /// Slots on their way, of this server or of the primary it copies.
    pub moving: BTreeMap<Slot, Move>,
    /// Goes up whenever who serves what was worked out again.
    pub revision: u64,
}

const NOBODY: u16 = u16::MAX;

impl View {
    /// A server that knows only itself.
    pub fn alone(ip: String, port: u16) -> Self {
        Self::of(Member {
            id: new_id(),
            ip,
            port,
            epoch: 0,
            version: 1,
            shard: new_id(),
            slots: Slots::default(),
            primary: None,
        })
    }

    fn of(me: Member) -> Self {
        let mut view = Self {
            current_epoch: me.epoch,
            me,
            others: BTreeMap::new(),
            owners: Vec::new(),
            serving: Vec::new(),
            assigned: 0,
            served: BTreeMap::new(),
            voted: 0,
            copied: None,
            moving: BTreeMap::new(),
            revision: 0,
        };
        view.settle();
        view
    }

    /// The member of `id`, this server included.
    pub fn member(&self, id: &str) -> Option<&Member> {
        match id == self.me.id {
            true => Some(&self.me),
            false => self.others.get(id),
        }
    }

    /// All of them, this server first.
    pub fn members(&self) -> impl Iterator<Item = &Member> {
        std::iter::once(&self.me).chain(self.others.values())
    }

    /// Who serves `slot`.
    pub fn owner(&self, slot: Slot) -> Option<&Member> {
        let at = self.owners[slot.index()];
        self.member(self.serving.get(usize::from(at))?)
    }

    /// Slots that someone serves.
    pub fn assigned(&self) -> usize {
        self.assigned
    }

    /// The slots `id` serves: those it claims that no higher epoch took.
    pub fn served(&self, id: &str) -> Slots {
        self.served.get(id).cloned().unwrap_or_default()
    }

    /// The primaries that serve a slot, who say which servers have failed and
    /// which replica takes over.
    pub fn voters(&self) -> impl Iterator<Item = &str> {
        self.served.keys().map(String::as_str)
    }

    /// Members that serve a slot.
    pub fn size(&self) -> usize {
        self.served.len()
    }

    /// The replicas of `id`.
    pub fn replicas<'a>(&'a self, id: &'a str) -> impl Iterator<Item = &'a Member> {
        self.members()
            .filter(move |m| m.primary.as_deref() == Some(id))
    }

    /// Gives `slot` to the member `id`, over what anyone claims.
    pub fn assign(&mut self, slot: Slot, id: &str) {
        let imported = matches!(self.moving.remove(&slot), Some(Move::From(_)));
        self.me.slots.set(slot, false);
        self.others
            .values_mut()
            .for_each(|m| m.slots.set(slot, false));

        if id != self.me.id {
            if let Some(member) = self.others.get_mut(id) {
                member.slots.set(slot, true);
            }
        } else {
            self.me.slots.set(slot, true);
            let highest = self.others.values().all(|m| m.epoch < self.me.epoch);

            // The claim has to win over that of the server it came from, which
            // no vote is asked for.
            if imported && !(self.me.epoch > 0 && highest) {
                self.take_new_epoch();
            }
        }

        self.changed();
    }

    /// Takes over what the primary of this replica served, in `epoch`.
    pub fn take_over(&mut self, epoch: u64) {
        let Some(primary) = self.me.primary.take() else {
            return;
        };

        self.me.slots = self.served(&primary);
        self.me.epoch = epoch;
        self.current_epoch = self.current_epoch.max(epoch);
        self.changed();
    }

    /// Keeps a shard to one primary: the one that serves its slots. Within a
    /// shard only, so that no server is made to drop data of its own for that of
    /// a stranger. Returns whether this server changed whom it copies.
    pub fn follow_shard(&mut self) -> bool {
        let serves = |id: &str| self.served.contains_key(id);
        // Whoever has taken the place of the one this server copies, or of itself.
        let heir = self
            .others
            .values()
            .find(|m| m.shard == self.me.shard && m.primary.is_none() && serves(&m.id));
        let next = match &self.me.primary {
            None if !serves(&self.me.id) => heir.map(|m| m.id.clone()),
            Some(primary) if !serves(primary) => heir.map(|m| m.id.clone()).or_else(|| {
                // A replica has no replicas: copy what it copies.
                let theirs = self.others.get(primary)?.primary.clone()?;
                (theirs != self.me.id).then_some(theirs)
            }),
            _ => None,
        };

        match next {
            Some(next) if self.me.primary.as_ref() != Some(&next) => {
                self.me.primary = Some(next);
                self.changed();
                true
            }
            _ => false,
        }
    }

    /// Works out who serves what, after any member changed. A slot that two claim
    /// goes to the higher epoch, and this server gives up what it lost. One that
    /// another had and nobody claims stays with it, as word of its new owner may
    /// be on the way.
    pub fn settle(&mut self) {
        let mut claims: Vec<&Member> = self.members().collect();
        claims.sort_by(|a, b| (a.epoch, &a.id).cmp(&(b.epoch, &b.id)));
        let mut owners = vec![NOBODY; SLOTS];

        for (at, member) in claims.iter().enumerate() {
            for slot in member.slots.iter() {
                owners[slot.index()] = at as u16;
            }
        }

        let serving: Vec<String> = claims.iter().map(|m| m.id.clone()).collect();

        // What this server gives up, it knows to be given up.
        for (slot, &before) in self.owners.iter().enumerate() {
            if owners[slot] != NOBODY {
                continue;
            }

            let id = self.serving.get(usize::from(before));
            let kept = id.filter(|&id| *id != self.me.id);

            if let Some(at) = kept.and_then(|id| serving.iter().position(|s| s == id)) {
                owners[slot] = at as u16;
            }
        }

        let mine = serving.iter().position(|id| *id == self.me.id);
        let lost: Vec<Slot> = self
            .me
            .slots
            .iter()
            .filter(|slot| Some(usize::from(owners[slot.index()])) != mine)
            .collect();

        if !lost.is_empty() {
            for slot in lost {
                self.me.slots.set(slot, false);
            }

            self.raise_version();
        }

        self.assigned = owners.iter().filter(|&&at| at != NOBODY).count();
        self.revision = self.revision.wrapping_add(1);
        self.served.clear();

        for (slot, &at) in owners.iter().enumerate() {
            if let Some(id) = serving.get(usize::from(at)) {
                let slots = self.served.entry(id.clone()).or_default();
                slots.set(Slot::wrapping(slot as u64), true);
            }
        }

        // A move is over once the slot has changed hands.
        let holder = self.me.primary.as_ref().unwrap_or(&self.me.id);
        let held = self.served.get(holder);
        self.moving.retain(|&slot, way| {
            let serves = held.is_some_and(|slots| slots.has(slot));
            matches!(way, Move::To(_)) == serves
        });
        self.owners = owners;
        self.serving = serving;
    }

    /// Takes in what is told of a member. Returns whether anything changed.
    pub fn learn(&mut self, mut told: Member) -> bool {
        if told.id == self.me.id {
            return false;
        }

        if let Some(known) = self.others.get(&told.id) {
            // What it has said since has been heard already.
            if told.version <= known.version {
                return false;
            }

            // Whoever passed it on may not know where it is.
            if told.ip.is_empty() {
                told.ip.clone_from(&known.ip);
            }
        }

        self.current_epoch = self.current_epoch.max(told.epoch);
        // Two primaries must not have the same epoch: of those, one takes a new
        // one.
        let primaries = self.me.primary.is_none() && told.primary.is_none();
        let collides = primaries && told.epoch == self.me.epoch && self.me.id < told.id;
        self.others.insert(told.id.clone(), told);

        if collides {
            self.take_new_epoch();
            self.raise_version();
        }

        self.settle();
        true
    }

    /// Gives this server an epoch above all it knows of, so that its claims win.
    pub fn take_new_epoch(&mut self) {
        // Others may tell of any number, up to the largest.
        self.current_epoch = self.current_epoch.saturating_add(1);
        self.me.epoch = self.current_epoch;
    }

    fn raise_version(&mut self) {
        self.me.version = self.me.version.saturating_add(1);
    }

    /// Notes that this server changed something about itself.
    pub fn changed(&mut self) {
        self.raise_version();
        self.settle();
    }

    /// Writes the file, in place of the old one only once it is whole.
    pub fn save(&self, path: &Path) -> io::Result<()> {
        let mut text = format!(
            "epoch {}\nvoted {}\nmyself {}\n",
            self.current_epoch,
            self.voted,
            self.me.record()
        );

        if let Some(shard) = &self.copied {
            let _ = writeln!(text, "copied {shard}");
        }

        for (&slot, way) in &self.moving {
            let _ = writeln!(text, "moving {}", way.text(slot));
        }

        for member in self.others.values() {
            let _ = writeln!(text, "node {}", member.record());
        }

        let mut new = path.as_os_str().to_owned();
        new.push(".new");
        let mut file = std::fs::File::create(&new)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(new, path)
    }

    /// Reads what `save` wrote. `None` if there is no such file yet.
    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        let text = match std::fs::read_to_string(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            text => text?,
        };
        let damaged = || io::Error::other(format!("{}: not a cluster file", path.display()));
        let (mut epoch, mut me, mut others) = (0, None, BTreeMap::new());
        let (mut voted, mut copied) = (0, None);
        let mut moving = BTreeMap::new();

        for line in text.lines() {
            let (word, rest) = line.split_once(' ').ok_or_else(damaged)?;

            match word {
                "epoch" => epoch = rest.parse().map_err(|_| damaged())?,
                "voted" => voted = rest.parse().map_err(|_| damaged())?,
                "copied" => copied = Some(rest.to_string()),
                "moving" => moving.extend([Move::parse(rest).ok_or_else(damaged)?]),
                "myself" => me = Some(Member::parse(rest).ok_or_else(damaged)?),
                "node" => {
                    let member = Member::parse(rest).ok_or_else(damaged)?;
                    others.insert(member.id.clone(), member);
                }
                _ => return Err(damaged()),
            }
        }

        let mut view = Self::of(me.ok_or_else(damaged)?);
        view.others = others;
        view.current_epoch = epoch;
        (view.voted, view.copied) = (voted, copied);
        view.moving = moving;
        view.settle();
        Ok(Some(view))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slots(ranges: &str) -> Slots {
        let mut slots = Slots::default();

        for range in ranges.split(',') {
            slots.add_range(range).unwrap();
        }

        slots
    }

    #[test]
    fn a_replica_takes_over_and_the_old_primary_follows_it() {
        let mut old = View::alone(String::new(), 1);
        old.me.epoch = 1;
        old.me.slots = slots("0-9");
        old.changed();
        let mut replica = View::alone(String::new(), 2);
        replica.me.shard = old.me.shard.clone();
        replica.me.primary = Some(old.me.id.clone());
        replica.changed();
        replica.learn(old.me.clone());
        old.learn(replica.me.clone());

        replica.take_over(5);
        assert_eq!(replica.served(&replica.me.id), slots("0-9"));
        assert!(!replica.follow_shard(), "it has nobody to follow");

        assert!(old.learn(replica.me.clone()));
        assert!(old.follow_shard());
        assert_eq!(old.me.primary.as_ref(), Some(&replica.me.id));
        assert!(old.me.slots.is_empty());
    }

    #[test]
    fn a_slot_changes_hands() {
        let mut from = View::alone(String::new(), 1);
        from.me.epoch = 1;
        from.me.slots = slots("0-9");
        from.changed();
        let mut to = View::alone(String::new(), 2);
        to.learn(from.me.clone());
        from.learn(to.me.clone());
        let slot = Slot::wrapping(3);
        from.moving.insert(slot, Move::To(to.me.id.clone()));
        to.moving.insert(slot, Move::From(from.me.id.clone()));
        let text = to.moving[&slot].text(slot);
        assert_eq!(Move::parse(&text), Some((slot, to.moving[&slot].clone())));

        to.assign(slot, &to.me.id.clone());
        assert!(to.me.epoch > from.me.epoch && to.moving.is_empty());
        // The server it came from needs no telling but the other's claim.
        assert!(from.learn(to.me.clone()));
        assert!(!from.me.slots.has(slot) && from.moving.is_empty());
        assert_eq!(from.owner(slot).map(|m| m.port), Some(2));
    }

    #[test]
    fn a_slot_keeps_its_owner_until_another_claims_it() {
        let mut other = View::alone(String::new(), 1);
        other.me.slots = slots("0-9");
        other.changed();
        let mut view = View::alone(String::new(), 2);
        view.learn(other.me.clone());
        other.me.slots = slots("0-8");
        other.changed();
        view.learn(other.me.clone());
        assert_eq!(view.assigned(), 10);

        // Its own it gives up at once.
        view.me.slots = slots("10");
        view.changed();
        view.me.slots = Slots::default();
        view.changed();
        assert_eq!(view.assigned(), 10);
    }

    #[test]
    fn a_record_reads_back() {
        let mut member = View::alone(String::new(), 7000).me;
        assert_eq!(Member::parse(&member.record()), Some(member.clone()));
        member.ip = "::1".into();
        member.slots = slots("0-5,7,16383");
        member.primary = Some(new_id());
        assert_eq!(member.slots.text(" "), "0-5 7 16383");
        assert_eq!(member.slots.len(), 8);
        assert_eq!(Member::parse(&member.record()), Some(member));
        assert_eq!(Member::parse("short - 1 0 0 x -"), None);
        assert!(Slots::default().add_range("9-3").is_none());
        assert!(Slots::default().add_range("16384").is_none());
    }

    #[test]
    fn the_higher_epoch_has_a_slot_that_two_claim() {
        let mut view = View::alone("a".into(), 1);
        view.me.slots = slots("0-9");
        view.changed();
        let mut other = View::alone("b".into(), 2).me;
        (other.epoch, other.slots) = (1, slots("5-19"));
        view.others.insert(other.id.clone(), other.clone());
        view.settle();

        assert_eq!(view.me.slots.text(" "), "0-4");
        assert_eq!(view.owner(Slot::wrapping(7)), Some(&other));
        assert_eq!(view.owner(Slot::wrapping(20)), None);
        assert_eq!((view.assigned(), view.size()), (20, 2));
    }

    #[test]
    fn what_is_told_is_learned_once_and_newer_wins() {
        let mut view = View::alone("a".into(), 1);
        let mut other = View::alone("b".into(), 2).me;
        other.epoch = 3;
        assert!(view.learn(other.clone()));
        assert!(!view.learn(other.clone()), "nothing new");
        (other.version, other.slots, other.ip) = (2, slots("1"), String::new());
        assert!(view.learn(other.clone()));
        assert_eq!(view.others[&other.id].ip, "b", "the address is kept");
        assert_eq!(view.current_epoch, 3);
        assert!(!view.learn(view.me.clone()), "it knows itself best");
    }

    #[test]
    fn of_two_with_one_epoch_one_takes_another() {
        let mut a = View::alone("a".into(), 1);
        let mut b = View::alone("b".into(), 2);
        let (first, second) = (a.me.clone(), b.me.clone());
        a.learn(second);
        b.learn(first);
        assert_ne!(a.me.epoch, b.me.epoch);
    }

    #[test]
    fn what_is_saved_is_loaded() {
        let path = std::env::temp_dir().join(format!("mq-kv-nodes-{}", new_id()));
        assert!(View::load(&path).unwrap().is_none());
        let mut view = View::alone("127.0.0.1".into(), 1);
        view.me.slots = slots("100-200");
        view.current_epoch = 4;
        view.changed();
        view.save(&path).unwrap();

        let back = View::load(&path).unwrap().unwrap();
        assert_eq!(back.me, view.me);
        assert_eq!(back.current_epoch, 4);
        assert_eq!(back.assigned(), 101);
        std::fs::remove_file(path).unwrap();
    }
}
