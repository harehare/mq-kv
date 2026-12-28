//! `FAILOVER`: has a replica take over without losing a write.
//!
//! The primary holds writes back until a replica has all of them. It then becomes
//! a replica of that one itself, and says in its `SYNC` that the other is to take
//! over. The writes held back are refused after that, naming the new primary.
//!
//! In a group the primary cannot name its successor, but only have it stand for
//! election first; see `election.rs`.

use crate::address::Address;
use std::time::{Duration, Instant};

use super::{Replica, Store};
use crate::command::parse_int;
use crate::db::Bytes;
use crate::resp::Reply;

/// Ends a `SYNC` that asks a replica to take over, if it has all there is.
pub(super) const TAKE_OVER: &[u8] = b"FAILOVER";
/// Like it, but whatever the replica has.
pub(super) const TAKE_OVER_ANYWAY: &[u8] = b"FORCE";

#[derive(Debug, Clone, Copy, PartialEq)]
enum Stage {
    /// Waiting for a replica to have everything.
    CatchingUp,
    /// Following the replica, which has not agreed yet.
    Asking,
    /// The same, but the link broke before an answer: it may have taken over.
    Unsure,
    /// In a group: no longer the primary, until there is a new one.
    Voting,
}

/// The longest a group holds back writes for a new primary. Without the one that
/// was to follow, others are elected in about this time.
const VOTING: Duration = Duration::from_secs(4);

pub(super) struct Failover {
    /// The replica to take over, or whichever is ready first.
    target: Option<Address>,
    deadline: Option<Instant>,
    /// Whether to go on when the time is up, rather than give up.
    force: bool,
    stage: Stage,
}

/// What `FAILOVER` was told.
#[derive(Default)]
struct Options {
    target: Option<Address>,
    timeout: Option<Duration>,
    force: bool,
}

fn error(message: impl Into<String>) -> Reply {
    Reply::Error(message.into())
}

impl Options {
    fn parse(mut args: &[Bytes]) -> Result<Self, Reply> {
        let syntax = || error("ERR syntax error");
        let mut options = Self::default();

        while let [word, rest @ ..] = args {
            args = match (word.to_ascii_uppercase().as_slice(), rest) {
                (b"TO", [host, port, rest @ ..]) if options.target.is_none() => {
                    let number = parse_int(port).map_err(|e| error(e.message()))?;
                    let port = u16::try_from(number).map_err(|_| not_a_replica())?;
                    options.target = Some(Address::new(String::from_utf8_lossy(host), port));
                    rest
                }
                (b"TIMEOUT", [time, rest @ ..]) if options.timeout.is_none() => {
                    let time = parse_int(time).map_err(|e| error(e.message()))?;
                    let time = u64::try_from(time).ok().filter(|&t| t > 0);
                    let time =
                        time.ok_or_else(|| error("ERR FAILOVER timeout must be greater than 0"))?;
                    options.timeout = Some(Duration::from_millis(time));
                    rest
                }
                (b"FORCE", rest) if !options.force => {
                    options.force = true;
                    rest
                }
                _ => return Err(syntax()),
            };
        }

        Ok(options)
    }
}

fn not_a_replica() -> Reply {
    error("ERR FAILOVER target HOST and PORT is not a replica.")
}

impl Store {
    /// `FAILOVER [TO host port [FORCE]] [TIMEOUT ms]` and `FAILOVER ABORT`
    pub(super) fn failover_command(&mut self, args: &[Bytes]) -> Reply {
        let result = match args {
            [_, abort] if abort.eq_ignore_ascii_case(b"ABORT") => self.abort_failover(),
            [_, options @ ..] => {
                Options::parse(options).and_then(|options| self.start_failover(options))
            }
            [] => Ok(()),
        };
        result.map_or_else(|refused| refused, |()| Reply::ok())
    }

    fn start_failover(&mut self, options: Options) -> Result<(), Reply> {
        if self.failover.is_some() {
            return Err(error("ERR FAILOVER already in progress."));
        }

        if self.group.is_some() && options.force {
            return Err(error("ERR a group cannot give up writes with FORCE"));
        }

        if self.cluster.is_some() {
            return Err(error("ERR FAILOVER not allowed in cluster mode."));
        }

        if self.is_replica() {
            return Err(error("ERR FAILOVER is not valid when server is a replica."));
        }

        if self.is_replaced() {
            return Err(error("ERR this primary has been replaced by a newer one"));
        }

        if self.replicas.is_empty() {
            return Err(error("ERR FAILOVER requires connected replicas."));
        }

        if options.force && (options.target.is_none() || options.timeout.is_none()) {
            return Err(error(
                "ERR FAILOVER with force option requires both a timeout and target HOST and IP.",
            ));
        }

        if let Some(target) = &options.target {
            let mut replicas = self.replicas.values();
            let replica = replicas.find(|r| r.address.as_ref() == Some(target));

            if replica.ok_or_else(not_a_replica)?.copying.is_some() {
                return Err(error("ERR FAILOVER target replica is not online."));
            }
        }

        let deadline = match options.timeout {
            None => None,
            Some(time) => Some(
                Instant::now()
                    .checked_add(time)
                    .ok_or_else(|| error("ERR timeout is out of range"))?,
            ),
        };

        self.failover = Some(Failover {
            target: options.target,
            deadline,
            force: options.force,
            stage: Stage::CatchingUp,
        });
        // Those with nothing new to report say nothing by themselves.
        self.ask_acks = true;
        Ok(())
    }

    fn abort_failover(&mut self) -> Result<(), Reply> {
        let failover = self.failover.as_ref();
        let stage = failover.map(|f| f.stage);

        match stage {
            None => return Err(error("ERR No failover in progress.")),
            Some(Stage::CatchingUp) => self.failover = None,
            Some(Stage::Voting) => {
                return Err(error("ERR the group is choosing a primary already"));
            }
            Some(Stage::Asking | Stage::Unsure) => self.take_back("it was aborted"),
        }

        Ok(())
    }

    /// Whether writes must wait to see who takes them. Not once that is unknown:
    /// it could be for long.
    pub(super) fn holds_writes_for_failover(&self) -> bool {
        self.failover
            .as_ref()
            .is_some_and(|f| f.stage != Stage::Unsure)
    }

    /// For `INFO`, in Valkey's words.
    pub(super) fn failover_state(&self) -> &'static str {
        match self.failover.as_ref().map(|f| f.stage) {
            None => "no-failover",
            Some(Stage::CatchingUp) => "waiting-for-sync",
            Some(Stage::Asking | Stage::Unsure | Stage::Voting) => "failover-in-progress",
        }
    }

    pub(super) fn failover_deadline(&self) -> Option<Instant> {
        let failover = self.failover.as_ref();
        let waiting = failover.filter(|f| matches!(f.stage, Stage::CatchingUp | Stage::Voting));
        waiting.and_then(|f| f.deadline)
    }

    /// Whether a group is about to have a new primary in place of this one.
    pub(super) fn is_handing_over(&self) -> bool {
        self.failover
            .as_ref()
            .is_some_and(|f| f.stage == Stage::Voting)
    }

    /// Forgets a failover not yet begun, as another primary has come first.
    pub(super) fn stop_failover(&mut self) {
        self.failover
            .take_if(|failover| failover.stage == Stage::CatchingUp);
    }

    /// Hands over once a replica is ready, or gives up.
    pub(super) fn tend_failover(&mut self) {
        let Some(failover) = &self.failover else {
            return;
        };

        let late = failover.deadline.is_some_and(|at| at <= Instant::now());

        if failover.stage == Stage::Voting && late {
            eprintln!("mq-kv: the group has no new primary yet");
            self.failover = None;
            return;
        }

        if failover.stage != Stage::CatchingUp {
            return;
        }

        let whole =
            |r: &&Replica| r.copying.is_none() && r.acked.is_some_and(|at| at >= self.offset());
        // In a group, no reply may be left that waits for a majority.
        let enough = self.group.is_none()
            || self.replicas.values().filter(whole).count() >= self.sync_needed();
        let mut ready = self.replicas.values().filter(whole).filter(|_| enough);
        let ready = ready.find(|r| {
            let wanted = failover.target.is_none() || r.address == failover.target;
            wanted && r.address.is_some()
        });

        // What it lacks is given up only once its time is over.
        let force = ready.is_none() && late && failover.force;
        let target = match ready {
            Some(replica) => replica.address.clone(),
            None if force => failover.target.clone(),
            None => None,
        };

        if let Some(target) = target {
            let in_group = self.group.is_some();

            if let Some(failover) = &mut self.failover {
                failover.force = force;
                failover.stage = if in_group {
                    failover.deadline = Some(Instant::now() + VOTING);
                    Stage::Voting
                } else {
                    Stage::Asking
                };
            }

            eprintln!("mq-kv: handing over to {target}");

            if in_group {
                self.hand_over(&target);
            } else {
                self.follow(target);
            }
        } else if late {
            eprintln!("mq-kv: no replica caught up in time to take over");
            self.failover = None;
        }
    }

    /// The word for the `SYNC` that asks the other to take over.
    pub(super) fn take_over_word(&self) -> Option<&'static [u8]> {
        let failover = self.failover.as_ref()?;

        match failover.stage {
            Stage::CatchingUp | Stage::Voting => None,
            _ if failover.force => Some(TAKE_OVER_ANYWAY),
            _ => Some(TAKE_OVER),
        }
    }

    /// The other took over: its stream has begun.
    pub(super) fn finish_failover(&mut self) {
        if self.failover.take().is_some()
            && let Some(primary) = &self.primary
        {
            eprintln!("mq-kv: {primary} took over");
        }
    }

    /// The link to the replica that was to take over failed. `asked` tells whether
    /// it may have done so all the same.
    pub(super) fn failover_failed(&mut self, why: &str, asked: bool) {
        // A group elects a primary whatever becomes of one link.
        let failover = self.failover.as_mut();
        let Some(failover) = failover.filter(|f| f.stage != Stage::Voting) else {
            return;
        };

        if asked {
            failover.stage = Stage::Unsure;
        }

        // Two primaries would be worse than none.
        if failover.stage == Stage::Unsure {
            eprintln!("mq-kv: not known whether the replica took over: {why}");
        } else {
            self.take_back(why);
        }
    }

    /// Goes on as the primary.
    fn take_back(&mut self, why: &str) {
        eprintln!("mq-kv: still the primary, as the failover failed: {why}");
        self.failover = None;
        self.promote();
    }

    /// Takes over from a primary that asks for it in its `SYNC`, unless what it has
    /// up to `held` is more than there is here.
    pub(super) fn take_over(&mut self, held: bool, word: &[u8]) -> Result<(), Reply> {
        if self.group.is_some() {
            return Err(error("ERR the group chooses its primary"));
        }

        if !held && word != TAKE_OVER_ANYWAY {
            return Err(error("ERR this replica lacks some of the data"));
        }

        eprintln!("mq-kv: taking over as the primary");
        self.promote();
        Ok(())
    }
}
