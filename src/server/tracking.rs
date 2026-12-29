//! `CLIENT TRACKING`: tells clients that cache what they read when it changes.
//!
//! Which client read which key is remembered up to the next change of the key,
//! which is told once. A client can ask for all changes under a prefix instead,
//! and then nothing is remembered for it.

use std::collections::{BTreeSet, HashMap, HashSet};

use super::{ClientId, Store};
use crate::command::Logged;
use crate::command::table::{self, Category, Command, KeyCmd, MemoryCmd, Spec};
use crate::db::{Bytes, DbIndex, DbSet};
use crate::dict::Dict;
use crate::entry::Trail;
use crate::eviction::Rng;
use crate::hash::Trusted;
use crate::resp::{Protocol, Reply};

/// Where a RESP2 client gets the messages, which must be subscribed.
const CHANNEL: &[u8] = b"__redis__:invalidate";
/// More keys than this are given back to the allocator on another thread.
const MANY: usize = 10_000;

/// Which reads of a client are remembered.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Choice {
    All,
    /// Those after `CLIENT CACHING YES`.
    OptIn,
    /// All but those after `CLIENT CACHING NO`.
    OptOut,
}

enum Mode {
    Reads {
        choice: Choice,
        /// `CLIENT CACHING` was run for the next command.
        caching: bool,
    },
    /// Every change of a key that starts with one of these.
    Broadcast(BTreeSet<Bytes>),
}

impl Trail for Vec<ClientId> {}

struct Tracker {
    mode: Mode,
    /// Who gets the messages, if not the client itself.
    redirect: Option<ClientId>,
    /// That client was found to be gone.
    broken: bool,
    /// Its own changes are not told.
    no_loop: bool,
}

pub(super) struct Tracking {
    clients: HashMap<ClientId, Tracker, Trusted>,
    /// Those of `clients` that broadcast.
    broadcasting: HashSet<ClientId, Trusted>,
    /// Who may have each key, in order. Some may be gone, or have stopped.
    readers: Dict<Vec<ClientId>>,
    /// Keys changed since those broadcasting were last told, with who did it.
    changed: HashMap<Bytes, (Option<ClientId>, DbSet)>,
    /// How many of the changes in the log have been told. In a transaction they
    /// stay there until its end, but a read counts from where it is.
    told: usize,
    rng: Rng,
}

impl Default for Tracking {
    fn default() -> Self {
        Self {
            clients: HashMap::default(),
            broadcasting: HashSet::default(),
            readers: Dict::new(),
            changed: HashMap::new(),
            told: 0,
            rng: Rng::seeded(1),
        }
    }
}

/// What `CLIENT TRACKING ON` was told.
#[derive(Default)]
struct Options {
    redirect: Option<ClientId>,
    broadcast: bool,
    prefixes: Vec<Bytes>,
    opt_in: bool,
    opt_out: bool,
    no_loop: bool,
}

fn error(message: impl Into<String>) -> Reply {
    Reply::Error(message.into())
}

fn bulk(text: &[u8]) -> Reply {
    Reply::Bulk(text.to_vec())
}

fn overlap(a: &[u8], b: &[u8]) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

impl Tracking {
    pub fn is_idle(&self) -> bool {
        self.clients.is_empty()
    }

    /// Its flags of `CLIENT LIST`.
    pub fn flags(&self, id: ClientId) -> &'static str {
        match self.clients.get(&id) {
            None => "",
            Some(tracker) => match (&tracker.mode, tracker.broken) {
                (Mode::Reads { .. }, false) => "t",
                (Mode::Reads { .. }, true) => "tR",
                (Mode::Broadcast(_), false) => "tB",
                (Mode::Broadcast(_), true) => "tRB",
            },
        }
    }

    pub fn clients(&self) -> usize {
        self.clients.len()
    }

    pub fn is_on(&self, id: ClientId) -> bool {
        self.clients.contains_key(&id)
    }

    /// The log is empty again.
    pub fn start_over(&mut self) {
        self.told = 0;
    }

    /// The first `to` changes in the log have been told.
    pub fn skip_to(&mut self, to: usize) {
        self.told = to;
    }

    /// Keeps a change for those broadcasting.
    fn note_change(&mut self, db: DbIndex, key: &[u8], by: Option<ClientId>) {
        match self.changed.get_mut(key) {
            Some((before, dbs)) => {
                *dbs = dbs.with(db);

                // Changed by several, so that it is news for each.
                if *before != by {
                    *before = None;
                }
            }
            None => {
                self.changed
                    .insert(key.to_vec(), (by, DbSet::NONE.with(db)));
            }
        }
    }

    /// How many keys it is remembered for who read them.
    pub fn keys(&self) -> usize {
        self.readers.len()
    }

    pub fn stop(&mut self, id: ClientId) {
        self.clients.remove(&id);
        self.broadcasting.remove(&id);

        if self.clients.is_empty() {
            self.forget_readers();
        }

        if self.broadcasting.is_empty() {
            self.changed = HashMap::new();
        }
    }

    fn forget_readers(&mut self) {
        let readers = std::mem::take(&mut self.readers);

        if readers.len() > MANY {
            std::thread::spawn(move || drop(readers));
        }
    }

    fn remember(&mut self, key: &[u8], id: ClientId) {
        let Some(ids) = self.readers.get_mut(key) else {
            self.readers.insert(key, vec![id]);
            return;
        };

        if ids.binary_search(&id).is_ok() {
            return;
        }

        // Before it grows, for a key that is read by one client after another but
        // never changes.
        if ids.len() == ids.capacity() {
            ids.retain(|id| self.clients.contains_key(id));
            ids.reserve(ids.len() + 1);
        }

        let at = ids.binary_search(&id).unwrap_or_else(|at| at);
        ids.insert(at, id);
    }
}

impl Options {
    fn parse(store: &Store, id: ClientId, mut args: &[Bytes]) -> Result<Self, Reply> {
        let mut options = Self::default();

        while let [word, rest @ ..] = args {
            args = match (word.to_ascii_uppercase().as_slice(), rest) {
                (b"REDIRECT", [to, rest @ ..]) => {
                    if options.redirect.is_some() {
                        return Err(error(
                            "ERR A client can only redirect to a single other client",
                        ));
                    }

                    let user = |id| store.sessions.get(&id).map(|s| &s.user);
                    // Another user's client is as good as none: it did not ask.
                    let to = store.numbered(to)?.filter(|&to| user(to) == user(id));
                    options.redirect = Some(to.ok_or_else(|| {
                        error("ERR The client ID you want redirect to does not exist")
                    })?);
                    rest
                }
                (b"PREFIX", [prefix, rest @ ..]) => {
                    options.prefixes.push(prefix.clone());
                    rest
                }
                (b"BCAST", rest) => {
                    options.broadcast = true;
                    rest
                }
                (b"OPTIN", rest) => {
                    options.opt_in = true;
                    rest
                }
                (b"OPTOUT", rest) => {
                    options.opt_out = true;
                    rest
                }
                (b"NOLOOP", rest) => {
                    options.no_loop = true;
                    rest
                }
                _ => return Err(error("ERR syntax error")),
            };
        }

        Ok(options)
    }

    /// The mode these ask for, given the one before.
    fn mode(self, before: Option<&Mode>) -> Result<Mode, Reply> {
        if !self.broadcast && !self.prefixes.is_empty() {
            return Err(error("ERR PREFIX option requires BCAST mode to be enabled"));
        }

        if before.is_some_and(|mode| matches!(mode, Mode::Broadcast(_)) != self.broadcast) {
            return Err(error(
                "ERR You can't switch BCAST mode on/off before disabling tracking for this \
                 client, and then re-enabling it with a different mode.",
            ));
        }

        if self.broadcast && (self.opt_in || self.opt_out) {
            return Err(error("ERR OPTIN and OPTOUT are not compatible with BCAST"));
        }

        let choice = match (self.opt_in, self.opt_out) {
            (true, true) => {
                return Err(error(
                    "ERR You can't specify both OPTIN mode and OPTOUT mode",
                ));
            }
            (true, false) => Choice::OptIn,
            (false, true) => Choice::OptOut,
            (false, false) => Choice::All,
        };

        let mut prefixes = match before {
            None => BTreeSet::new(),
            Some(Mode::Broadcast(prefixes)) => prefixes.clone(),
            Some(Mode::Reads { choice: before, .. }) => {
                if matches!(
                    (before, choice),
                    (Choice::OptIn, Choice::OptOut) | (Choice::OptOut, Choice::OptIn)
                ) {
                    return Err(error(
                        "ERR You can't switch OPTIN/OPTOUT mode before disabling tracking for \
                         this client, and then re-enabling it with a different mode.",
                    ));
                }

                BTreeSet::new()
            }
        };

        if !self.broadcast {
            return Ok(Mode::Reads {
                choice,
                caching: false,
            });
        }

        if self.prefixes.is_empty() {
            prefixes.insert(Vec::new());
            return Ok(Mode::Broadcast(prefixes));
        }

        for prefix in self.prefixes {
            if let Some(other) = prefixes.iter().find(|other| overlap(other, &prefix)) {
                return Err(error(format!(
                    "ERR Prefix '{}' overlaps with an existing prefix '{}'. Prefixes for a \
                     single client must not overlap.",
                    String::from_utf8_lossy(&prefix),
                    String::from_utf8_lossy(other)
                )));
            }

            prefixes.insert(prefix);
        }

        Ok(Mode::Broadcast(prefixes))
    }
}

impl Store {
    /// `CLIENT TRACKING ON|OFF option...`, given what follows `TRACKING`.
    pub(super) fn track(&mut self, id: ClientId, args: &[Bytes]) -> Reply {
        let [switch, options @ ..] = args else {
            return error("ERR syntax error");
        };
        let options = match Options::parse(self, id, options) {
            Ok(options) => options,
            Err(refused) => return refused,
        };

        if switch.eq_ignore_ascii_case(b"OFF") {
            self.tracking.stop(id);
            return Reply::ok();
        }

        if !switch.eq_ignore_ascii_case(b"ON") {
            return error("ERR syntax error");
        }

        let (redirect, no_loop) = (options.redirect, options.no_loop);
        let before = self.tracking.clients.get(&id).map(|t| &t.mode);
        let mode = match options.mode(before) {
            Ok(mode) => mode,
            Err(refused) => return refused,
        };

        if matches!(mode, Mode::Broadcast(_)) {
            self.tracking.broadcasting.insert(id);
        }

        let tracker = Tracker {
            mode,
            redirect,
            broken: false,
            no_loop,
        };
        self.tracking.clients.insert(id, tracker);
        Reply::ok()
    }

    /// `CLIENT CACHING YES|NO`
    pub(super) fn set_caching(&mut self, id: ClientId, answer: &[u8]) -> Reply {
        let tracker = self.tracking.clients.get_mut(&id);
        let mode = tracker.map(|t| &mut t.mode);
        let Some(mode) = mode else {
            return error(
                "ERR CLIENT CACHING can be called only when the client is in tracking mode with \
                 OPTIN or OPTOUT mode enabled",
            );
        };
        let yes = answer.eq_ignore_ascii_case(b"YES");

        if !yes && !answer.eq_ignore_ascii_case(b"NO") {
            return error("ERR syntax error");
        }

        match mode {
            Mode::Reads {
                choice: Choice::OptIn,
                caching,
            } if yes => *caching = true,
            Mode::Reads {
                choice: Choice::OptOut,
                caching,
            } if !yes => *caching = true,
            _ if yes => {
                return error(
                    "ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.",
                );
            }
            _ => {
                return error(
                    "ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.",
                );
            }
        }

        Reply::ok()
    }

    /// Ends what `CLIENT CACHING` said, after one command or transaction.
    pub(super) fn end_caching(&mut self, id: ClientId) {
        if self.tracking.is_idle() {
            return;
        }

        let queueing = self.sessions.get(&id).map(|s| s.transaction.is_some());

        if queueing != Some(true)
            && let Some(tracker) = self.tracking.clients.get_mut(&id)
            && let Mode::Reads { caching, .. } = &mut tracker.mode
        {
            *caching = false;
        }
    }

    /// `CLIENT GETREDIR`
    pub(super) fn redirection(&self, id: ClientId) -> Reply {
        match self.tracking.clients.get(&id) {
            None => Reply::Int(-1),
            Some(tracker) => Reply::count(tracker.redirect.map_or(0, ClientId::number)),
        }
    }

    /// `CLIENT TRACKINGINFO`
    pub(super) fn tracking_info(&self, id: ClientId) -> Reply {
        let mut flags = Vec::new();
        let mut names = Vec::new();

        match self.tracking.clients.get(&id) {
            None => flags.push("off"),
            Some(tracker) => {
                flags.push("on");

                match &tracker.mode {
                    Mode::Broadcast(prefixes) => {
                        flags.push("bcast");
                        names.extend(prefixes.iter().map(|p| bulk(p)));
                    }
                    Mode::Reads { choice, caching } => {
                        let (choice, given) = match choice {
                            Choice::All => (None, None),
                            Choice::OptIn => (Some("optin"), Some("caching-yes")),
                            Choice::OptOut => (Some("optout"), Some("caching-no")),
                        };
                        flags.extend(choice);
                        flags.extend(given.filter(|_| *caching));
                    }
                }

                flags.extend(tracker.no_loop.then_some("noloop"));
                flags.extend(tracker.broken.then_some("broken_redirect"));
            }
        }

        let flags = flags.into_iter().map(|f| bulk(f.as_bytes())).collect();
        Reply::Map(vec![
            bulk(b"flags"),
            Reply::Set(flags),
            bulk(b"redirect"),
            self.redirection(id),
            bulk(b"prefixes"),
            Reply::Array(names),
        ])
    }

    /// Remembers what a command that has just run read for a client.
    pub(super) fn remember_reads(&mut self, id: ClientId, spec: &Spec, args: &[Bytes]) {
        let reads = spec.category == Category::Read && !spec.command.is_watch();

        if self.tracking.is_idle() || !reads {
            return;
        }

        let mode = self.tracking.clients.get(&id).map(|t| &t.mode);
        let wanted = match mode {
            Some(Mode::Reads { choice, caching }) => match choice {
                Choice::All => true,
                Choice::OptIn => *caching,
                Choice::OptOut => !*caching,
            },
            _ => false,
        };

        if !wanted {
            return;
        }

        for key in spec.keys(args) {
            self.tracking.remember(key, id);
        }

        // Whoever has a key that is forgotten must take it for changed.
        while let Some(most) = self.config.tracked_keys
            && self.tracking.readers.len() > most.get()
        {
            let draw = self.tracking.rng.draw();
            let Some(key) = self.tracking.readers.random(draw).map(<[u8]>::to_vec) else {
                return;
            };
            self.tell_readers(&key, None);
        }
    }

    /// Tells of the changes in the log up to `to` that have not been told.
    pub(super) fn tell_changes(&mut self, to: usize) {
        let from = self.tracking.told;

        if to <= from {
            return;
        }

        if !self.tracking.is_idle() {
            let commands = self.log.take();

            for command in &commands[from..to] {
                self.tell_trackers(command);
            }

            self.log.put_back(commands);
        }

        self.tracking.told = to;
    }

    /// Tells of what `command`, a logged change, touches.
    pub(super) fn tell_trackers(&mut self, command: &Logged) {
        if self.tracking.is_idle() {
            return;
        }

        let Some(spec) = command.args.first().and_then(|name| table::lookup(name)) else {
            return;
        };

        match spec.command {
            // Names are remembered without their database.
            Command::Keys(KeyCmd::Flushall | KeyCmd::Flushdb | KeyCmd::Swapdb) => {
                self.tell_all_trackers();
            }
            // Recording that a note was read changes nothing a client can see.
            Command::Memory(MemoryCmd::Touch) => {}
            _ => {
                let by = self.running;

                for (db, key) in command.changed_keys(spec) {
                    if !self.tracking.broadcasting.is_empty() {
                        self.tracking.note_change(db, key, by);
                    }

                    self.tell_readers(key, by);
                }
            }
        }
    }

    /// Tells those who read `key` that it changed, but for `by` if it does not want
    /// to know.
    fn tell_readers(&mut self, key: &[u8], by: Option<ClientId>) {
        for id in self.tracking.readers.remove(key).unwrap_or_default() {
            let wants = self.tracking.clients.get(&id).is_some_and(|t| {
                matches!(t.mode, Mode::Reads { .. }) && !(t.no_loop && by == Some(id))
            });

            if wants {
                self.invalidate(id, Reply::Array(vec![bulk(key)]));
            }
        }
    }

    /// Says that every key may have changed.
    pub(super) fn tell_all_trackers(&mut self) {
        self.tracking.changed.clear();
        self.tracking.forget_readers();
        let ids: Vec<ClientId> = self.tracking.clients.keys().copied().collect();

        for id in ids {
            self.invalidate(id, Reply::Null);
        }
    }

    /// Tells those broadcasting of all that changed since the last time.
    pub(super) fn tell_broadcasters(&mut self) {
        if self.tracking.changed.is_empty() {
            return;
        }

        let changed = std::mem::take(&mut self.tracking.changed);
        let ids: Vec<ClientId> = self.tracking.broadcasting.iter().copied().collect();

        for id in ids {
            let Some(tracker) = self.tracking.clients.get(&id) else {
                continue;
            };
            let Mode::Broadcast(prefixes) = &tracker.mode else {
                continue;
            };
            let user = self.sessions.get(&id).and_then(|s| s.user.as_deref());
            let user = user.unwrap_or_default();

            let keys = changed.iter().filter(|(key, (by, dbs))| {
                !(tracker.no_loop && *by == Some(id))
                    && prefixes.iter().any(|p| key.starts_with(p))
                    // It would otherwise learn the names of keys it may not read.
                    && dbs.iter().any(|db| self.acl.may_read(user, db, key))
            });
            let keys: Vec<Reply> = keys.map(|(key, _)| bulk(key)).collect();

            if !keys.is_empty() {
                self.invalidate(id, Reply::Array(keys));
            }
        }
    }

    /// Sends the message about `keys` to a tracking client, or where it wants it.
    fn invalidate(&mut self, id: ClientId, keys: Reply) {
        let Some(tracker) = self.tracking.clients.get_mut(&id) else {
            return;
        };

        let to = match tracker.redirect {
            Some(to) if !self.sessions.contains_key(&to) => {
                tracker.broken = true;

                if self.protocol(id) == Protocol::Resp3 {
                    let broken = vec![bulk(b"tracking-redir-broken"), Reply::count(to.number())];
                    self.pubsub.push(id, broken);
                }

                return;
            }
            to => to.unwrap_or(id),
        };

        if self.protocol(to) == Protocol::Resp3 {
            self.pubsub.push(to, vec![bulk(b"invalidate"), keys]);
        } else if to != id && self.is_subscribed(to) {
            let message = vec![bulk(b"message"), bulk(CHANNEL), keys];
            self.pubsub.push(to, message);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mio::Token;

    #[test]
    fn readers_that_are_gone_do_not_pile_up() {
        let mut tracking = Tracking::default();

        for n in 0..10_000 {
            let id = ClientId::from(Token(n));
            let tracker = Tracker {
                mode: Mode::Reads {
                    choice: Choice::All,
                    caching: false,
                },
                redirect: None,
                broken: false,
                no_loop: false,
            };
            tracking.clients.insert(id, tracker);
            tracking.remember(b"k", id);
            // The last ten are there.
            tracking
                .clients
                .remove(&ClientId::from(Token(n.wrapping_sub(10))));
        }

        let ids = tracking.readers.get(b"k").unwrap();
        assert!(ids.is_sorted());
        assert!(ids.capacity() < 100, "{}", ids.capacity());
    }
}
