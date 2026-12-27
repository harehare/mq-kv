//! Choosing a primary among a fixed group of servers, after Raft.
//!
//! A replica that hears nothing from a primary for a while asks the others for
//! their votes, and a majority makes it the primary of a new term. A vote goes
//! only to a server whose data is at least as new as the voter's, and every write
//! that was answered is on a majority, so the two majorities share a server that
//! refuses anyone without it.
//!
//! No server votes within `PATIENCE` of hearing from a primary. That is longer
//! than the lease of `quorum.rs`, so an old primary has stopped answering before
//! there can be a new one.
//!
//! `FAILOVER` need not wait for that. The primary first stops being one, and only
//! then asks a replica that has everything to stand. As nobody leads any more, the
//! others may vote in that one election at once.

use crate::command::Logged;
use crate::position::{Offset, Term};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::{Duration, Instant};

use super::Store;
use super::replica::split_address;
use crate::db::Bytes;
use crate::eviction::Rng;
use crate::replication;
use crate::resp::Reply;

/// The least time without a primary before an election.
const PATIENCE: Duration = Duration::from_millis(1500);
/// Up to this much is added, so that servers seldom ask at the same time.
const SPREAD_MS: u64 = 1500;
/// How often a primary tells of itself while it lacks replicas.
const ANNOUNCE: Duration = Duration::from_millis(500);

/// What a round of questions is for.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Purpose {
    /// Would you vote for me? Asked first, so that a server that cannot win does
    /// not disturb the others with a new term.
    Sounding,
    Vote,
    /// A vote asked for because the primary handed over.
    HandedVote,
    Announcement,
    /// Stand for election, as I no longer lead.
    Handover,
}

struct Answer {
    round: u64,
    purpose: Purpose,
    yes: bool,
    /// The newest term the other has heard of.
    term: Term,
}

/// This server's place among the others.
pub(super) struct Group {
    /// The others.
    peers: Vec<String>,
    me: String,
    pub leading: bool,
    /// When a primary was last heard from. Set at the start too: this server may
    /// have been in touch with one just before it restarted.
    heard_at: Instant,
    /// When to call an election.
    deadline: Instant,
    announced: Option<Instant>,
    round: u64,
    asking: Option<Purpose>,
    votes: usize,
    answers: Receiver<Answer>,
    answer_to: Sender<Answer>,
    rng: Rng,
}

impl Group {
    pub fn me(&self) -> &str {
        &self.me
    }

    pub fn has(&self, member: &str) -> bool {
        self.peers.iter().any(|p| p == member)
    }

    fn put_off(&mut self) {
        let spread = Duration::from_millis(self.rng.draw() % SPREAD_MS);
        self.deadline = Instant::now() + PATIENCE + spread;
    }

    /// Something arrived from the primary.
    pub fn heard_primary(&mut self) {
        self.heard_at = Instant::now();
        self.asking = None;
        self.put_off();
    }

    pub fn stop_leading(&mut self) {
        self.leading = false;
        self.asking = None;
        self.put_off();
    }

    fn majority(&self) -> usize {
        self.peers.len().div_ceil(2) + 1
    }
}

fn number<T: std::str::FromStr>(arg: &[u8]) -> Option<T> {
    std::str::from_utf8(arg).ok()?.parse().ok()
}

fn args<const N: usize>(parts: [&str; N]) -> Vec<Bytes> {
    parts.map(|p| p.as_bytes().to_vec()).to_vec()
}

impl Store {
    /// Makes this server, reached by the others at `me`, one of `members`.
    pub fn join_group(&mut self, members: Vec<String>, me: &str) -> Result<(), String> {
        if let Some(bad) = members.iter().find(|m| split_address(m).is_none()) {
            return Err(format!("'{bad}' in the group is not HOST:PORT"));
        }

        let mut unique = members.clone();
        unique.sort();
        unique.dedup();

        if unique.len() != members.len() {
            return Err("a server is in the group twice".into());
        }

        if members.len() < 3 {
            return Err("a group needs at least 3 servers to lose one".into());
        }

        if !members.iter().any(|m| m == me) {
            return Err(format!("the group does not have this server, '{me}'"));
        }

        if self.aof.is_none() {
            return Err("a group needs --aof, to remember votes".into());
        }

        self.config.group_size = NonZeroUsize::new(members.len());
        let (answer_to, answers) = channel();
        let seed = std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), me);
        let now = Instant::now();
        let mut group = Group {
            peers: members.into_iter().filter(|m| m != me).collect(),
            me: me.to_string(),
            leading: false,
            heard_at: now,
            deadline: now,
            announced: None,
            round: 0,
            asking: None,
            votes: 0,
            answers,
            answer_to,
            rng: Rng::seeded(seed),
        };
        group.put_off();
        self.group = Some(group);
        Ok(())
    }

    /// A term that another server tells of, unless it cannot be true.
    fn term(&self, arg: &[u8]) -> Option<Term> {
        number::<Term>(arg).filter(|term| term.is_in_reach_of(self.terms.heard))
    }

    /// Periodic work: calls an election when due, or tells of this primary.
    pub(super) fn tend_group(&mut self) {
        let connected = self.replicas.len();
        let Some(group) = &mut self.group else {
            return;
        };

        if group.leading {
            let due = group.announced.is_none_or(|at| at.elapsed() >= ANNOUNCE);

            if connected < group.peers.len() && due {
                group.announced = Some(Instant::now());
                self.ask(Purpose::Announcement);
            }
        } else if Instant::now() >= group.deadline {
            self.ask(Purpose::Sounding);
        }
    }

    /// Puts a question to every other server. Answers arrive as events.
    fn ask(&mut self, purpose: Purpose) {
        self.ask_some(purpose, |_| true);
    }

    /// Puts a question to those servers that are `wanted`.
    fn ask_some(&mut self, purpose: Purpose, wanted: impl Fn(&(String, u16)) -> bool) {
        let (data, offset) = self.data_position();
        let heard = self.terms.heard;
        let (Some(group), Some(waker)) = (&mut self.group, &self.waker) else {
            return;
        };

        let question = match purpose {
            Purpose::Announcement => args(["LEADER", &heard.to_string(), &group.me]),
            Purpose::Handover => args(["LEADER", &heard.to_string(), &group.me, "STAND"]),
            Purpose::Sounding | Purpose::Vote | Purpose::HandedVote => {
                let sounding = purpose == Purpose::Sounding;
                let term = if sounding { heard.next() } else { heard };
                // Its own vote.
                group.votes = 1;
                group.asking = Some(purpose);
                group.round += 1;
                group.put_off();
                args([
                    "VOTE",
                    &term.to_string(),
                    &group.me,
                    &data.to_string(),
                    &offset.to_string(),
                    match purpose {
                        Purpose::Sounding => "SOUNDING",
                        Purpose::HandedVote => "HANDOVER",
                        _ => "VOTE",
                    },
                ])
            }
        };

        for peer in &group.peers {
            let Some((host, port)) = split_address(peer).filter(&wanted) else {
                continue;
            };
            let (round, question) = (group.round, question.clone());
            let credentials = self.config.primary.clone();
            let (answer_to, waker) = (group.answer_to.clone(), Arc::clone(waker));

            std::thread::spawn(move || {
                // One that does not answer says neither yes nor no.
                let Ok(reply) = replication::ask(&host, port, &credentials, &question) else {
                    return;
                };

                if let [yes, term] = reply.as_slice()
                    && let Some(term) = number(term)
                {
                    let answer = Answer {
                        round,
                        purpose,
                        yes: yes == b"1",
                        term,
                    };
                    let _ = answer_to.send(answer);
                    let _ = waker.wake();
                }
            });
        }
    }

    /// Takes the answers that have arrived.
    pub(super) fn count_votes(&mut self) {
        while let Some(group) = &mut self.group
            && let Ok(answer) = group.answers.try_recv()
        {
            if !answer.term.is_in_reach_of(self.terms.heard) {
                continue;
            }

            if answer.term > self.terms.heard {
                self.hear_of(answer.term);
                continue;
            }

            let current = answer.round == group.round && group.asking == Some(answer.purpose);

            if !current || !answer.yes {
                continue;
            }

            group.votes += 1;

            if group.votes < group.majority() {
                continue;
            }

            match answer.purpose {
                Purpose::Sounding => self.stand(Purpose::Vote),
                Purpose::Vote | Purpose::HandedVote => self.lead(),
                Purpose::Announcement | Purpose::Handover => {}
            }
        }
    }

    /// Stops being the primary, and has the replica at `target` stand for election.
    /// If that comes to nothing, there will be an election as after a crash.
    pub(super) fn hand_over(&mut self, target: &(String, u16)) {
        self.give_up_leading();
        self.ask_some(Purpose::Handover, |peer| peer == target);
    }

    /// Starts a new term and asks for votes in it.
    fn stand(&mut self, purpose: Purpose) {
        self.hear_of(self.terms.heard.next());
        self.terms.voted = self.group.as_ref().map(|g| g.me.clone());

        // A vote that may be forgotten must not count.
        match self.save_vote() {
            Ok(()) => self.ask(purpose),
            Err(e) => eprintln!("mq-kv: cannot stand for election: {e}"),
        }
    }

    /// Becomes the primary of the term just won.
    fn lead(&mut self) {
        self.terms.data = self.terms.heard;
        self.begin_history();
        let Some(group) = &mut self.group else {
            return;
        };

        group.leading = true;
        self.failover = None;
        group.asking = None;
        group.announced = None;
        // Something of this term, so that a replica that has the older data but does
        // not know yet that it is of this term does not count as having it.
        self.propagate(&Logged::first(vec![b"PING".to_vec()]));
        // Until a majority has all of it, some of this data may be only here.
        self.confirm_loaded_data();
        eprintln!("mq-kv: primary of term {}", self.terms.data);
        self.tend_group();
    }

    fn answer(&self, yes: bool) -> Reply {
        let term = self.terms.heard.to_string().into_bytes();
        let yes = if yes { b"1" } else { b"0" };
        Reply::Array(vec![Reply::Bulk(yes.to_vec()), Reply::Bulk(term)])
    }

    /// Whether a primary was in touch so lately that it may still be answering.
    fn has_primary(&self) -> bool {
        match &self.group {
            Some(group) if group.leading => !self.lacks_quorum(),
            Some(group) => group.heard_at.elapsed() < PATIENCE,
            None => true,
        }
    }

    /// `VOTE term candidate data-term offset SOUNDING|VOTE|HANDOVER`
    pub(super) fn vote(&mut self, args: &[Bytes]) -> Reply {
        let [_, term, candidate, data, offset, kind] = args else {
            return Reply::Error("ERR syntax error".into());
        };
        let (Some(term), Some(data), Some(offset)) =
            (self.term(term), self.term(data), number::<Offset>(offset))
        else {
            return Reply::Error("ERR syntax error".into());
        };
        let candidate = String::from_utf8_lossy(candidate).into_owned();

        if !self.group.as_ref().is_some_and(|g| g.has(&candidate)) {
            return Reply::Error("ERR not in the same group".into());
        }

        // The primary that was in touch has stopped by itself. Any later one has the
        // votes of a majority in this very term, or a newer one.
        let handed_over = kind == b"HANDOVER" && self.is_replica();

        if self.has_primary() && !handed_over || term < self.terms.heard {
            return self.answer(false);
        }

        let as_new = (data, offset) >= self.data_position();

        if kind == b"SOUNDING" {
            return self.answer(as_new && term > self.terms.heard);
        }

        self.hear_of(term);
        let free = self.terms.voted.as_ref().is_none_or(|v| *v == candidate);

        if !as_new || !free {
            return self.answer(false);
        }

        self.terms.voted = Some(candidate);

        if let Err(e) = self.save_vote() {
            // The vote stays, so that no one else gets it, but is not told.
            eprintln!("mq-kv: cannot save a vote: {e}");
            return self.answer(false);
        }

        if let Some(group) = &mut self.group {
            group.asking = None;
            group.put_off();
        }

        self.answer(true)
    }

    /// `LEADER term address [STAND]`, from a primary that wants this server as a
    /// replica, or from one that has stopped, to be its successor.
    pub(super) fn meet_leader(&mut self, args: &[Bytes]) -> Reply {
        let (term, leader, stand) = match args {
            [_, term, leader] => (term, leader, false),
            [_, term, leader, word] if word == b"STAND" => (term, leader, true),
            _ => return Reply::Error("ERR syntax error".into()),
        };
        let leader = String::from_utf8_lossy(leader).into_owned();
        let (Some(term), Some(target)) = (self.term(term), split_address(&leader)) else {
            return Reply::Error("ERR syntax error".into());
        };

        if !self.group.as_ref().is_some_and(|g| g.has(&leader)) {
            return Reply::Error("ERR not in the same group".into());
        }

        if stand {
            // Only right after that very primary: there may be a newer one.
            let next = self.is_replica()
                && term == self.terms.heard
                && term == self.terms.data
                && self.primary.as_ref() == Some(&target);

            if next {
                eprintln!("mq-kv: {leader} hands over");
                self.stand(Purpose::HandedVote);
            }

            return self.answer(next);
        }

        if term < self.terms.heard {
            return self.answer(false);
        }

        self.hear_of(term);

        if let Some(group) = &mut self.group {
            group.heard_primary();
        }

        if self.primary.as_ref() != Some(&target) {
            self.follow(target.0, target.1);
        }

        self.answer(true)
    }
}
