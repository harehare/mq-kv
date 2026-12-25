//! The path of every command: look it up, check it, then run or queue it.

use std::io;

use super::{ClientId, Close, Store};
use crate::command;
use crate::command::script::{self, Permit};
use crate::command::table::{self, Category, Command, ConnectionCmd, Spec, TransactionCmd};
use crate::db::Bytes;
use crate::resp::{Args, Reply};
use crate::stats::{self, Slow};

fn error(message: impl Into<String>) -> Reply {
    Reply::Error(message.into())
}

impl Store {
    /// Runs one non-empty command for a client. An error is fatal: the log could
    /// not be written. `None` means there is nothing to reply.
    pub(super) fn execute(&mut self, id: ClientId, mut args: Args) -> io::Result<Option<Reply>> {
        let Some(spec) = table::classify(&args) else {
            self.fail_transaction(id);
            return Ok(Some(command::unknown(&args[0])));
        };

        let now = self.clock.now_ms();

        if let Some(session) = self.sessions.get_mut(&id) {
            session.last_command = spec.name;
            session.active = now;
        }

        let reply = match self.check(id, &spec, &mut args) {
            Err(reply) => Some(reply),
            Ok(()) if self.queues(id, spec.command) => Some(self.queue(id, spec, args.clone())),
            Ok(()) => match self.run(id, &spec, &args)? {
                // Nothing there yet: the reply comes later.
                Some(empty @ (Reply::Null | Reply::NullArray)) if spec.blocks => {
                    self.block(id, spec, args.clone(), empty);
                    None
                }
                reply => reply,
            },
        };

        self.serve_blocked();

        // Reading the clock costs enough to skip when the slow log is off.
        let micros = if self.config.slower_than >= 0 {
            self.clock.lap()
        } else {
            0
        };

        self.stats.count(&spec, micros);
        self.log_if_slow(id, &spec, &args, micros);
        Ok(reply)
    }

    /// Everything that can refuse a command before it runs. A refusal inside
    /// `MULTI` makes `EXEC` fail too.
    fn check(&mut self, id: ClientId, spec: &Spec, args: &mut Args) -> Result<(), Reply> {
        let checked = if spec.accepts(args.len()) {
            self.authenticate(id, spec.command, args)
                .and_then(|()| self.check_subscribed(id, spec))
                .and_then(|()| self.check_access(id, spec, args))
                .and_then(|()| self.check_memory(spec))
        } else {
            Err(command::wrong_arity(spec))
        };

        if checked.is_err() {
            self.fail_transaction(id);
        }

        checked
    }

    /// Handles `AUTH`, alone or inside `HELLO`. `Err` is a reply that ends the
    /// command; on `Ok`, `args` is the command to run.
    fn authenticate(
        &mut self,
        id: ClientId,
        command: Command,
        args: &mut Args,
    ) -> Result<(), Reply> {
        let hello = command == Command::Connection(ConnectionCmd::Hello);

        let credentials = if command == Command::Connection(ConnectionCmd::Auth) {
            match args.as_slice() {
                [_, password] => {
                    if self.acl.anonymous().is_some() {
                        return Err(error(
                            "ERR AUTH <password> called without any password configured",
                        ));
                    }

                    Some((b"default".to_vec(), password.clone()))
                }
                [_, user, password] => Some((user.clone(), password.clone())),
                _ => return Err(error("ERR syntax error")),
            }
        } else if hello && args.len() >= 5 && args[2].eq_ignore_ascii_case(b"AUTH") {
            let found = Some((args[3].clone(), args[4].clone()));
            args.drain(2..5);
            found
        } else {
            None
        };

        let Some(session) = self.sessions.get_mut(&id) else {
            return Err(error("ERR no session"));
        };

        if let Some((user, password)) = credentials {
            let user = String::from_utf8_lossy(&user).into_owned();

            if !self.acl.authenticate(&user, &password) {
                return Err(error(
                    "WRONGPASS invalid username-password pair or user is disabled.",
                ));
            }

            session.user = Some(user);

            if !hello {
                return Err(Reply::ok());
            }
        }

        // Leaving and starting over need no identity.
        let open = matches!(
            command,
            Command::Connection(ConnectionCmd::Quit | ConnectionCmd::Reset)
        );

        if session.user.is_none() && !open {
            return Err(error("NOAUTH Authentication required."));
        }

        Ok(())
    }

    /// Whether the client's user may run this, here.
    pub(super) fn check_access(
        &self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
    ) -> Result<(), Reply> {
        if spec.category != Category::Connection || spec.command.is_watch() {
            let user = self.sessions.get(&id).and_then(|s| s.user.as_deref());
            self.acl
                .check(user.unwrap_or_default(), spec, args)
                .map_err(Reply::Error)?;
        }

        if spec.category == Category::Write && self.is_replica() {
            return Err(error(
                "READONLY You can't write against a read only replica.",
            ));
        }

        Ok(())
    }

    /// Evicts if needed. A replica takes whatever its primary holds.
    fn check_memory(&mut self, spec: &Spec) -> Result<(), Reply> {
        if !self.is_replica() && !self.free_memory() && spec.grows {
            return Err(error(
                "OOM command not allowed when used memory > 'maxmemory'.",
            ));
        }

        Ok(())
    }

    /// Runs a checked command. `None` means there is nothing to reply.
    pub(super) fn run(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
    ) -> io::Result<Option<Reply>> {
        let reply = match spec.command {
            Command::Server(c) => return self.server_command(id, c, args),
            Command::PubSub(c) => self.pubsub_command(id, c, args),
            Command::Transaction(c) => return self.transaction_command(id, c, args),
            Command::Connection(ConnectionCmd::Quit) => {
                if let Some(session) = self.sessions.get_mut(&id) {
                    session.close = Some(Close::AfterReply);
                }

                Reply::ok()
            }
            Command::Connection(ConnectionCmd::Reset) => self.reset(id),
            Command::Connection(ConnectionCmd::Ping) if self.is_subscribed(id) => {
                let message = args.get(1).cloned().unwrap_or_default();
                Reply::Array(vec![Reply::Bulk(b"pong".to_vec()), Reply::Bulk(message)])
            }
            Command::Script(_) => self.run_script(id, args),
            data => self.run_on_data(data, args),
        };

        Ok(Some(reply))
    }

    /// A script may only run what its caller could run directly.
    fn run_script(&mut self, id: ClientId, args: &[Bytes]) -> Reply {
        let user = self.sessions.get(&id).and_then(|s| s.user.as_deref());
        let user = user.unwrap_or_default();
        let may = |name: &str| {
            // The keys are checked against those the script declared.
            table::lookup(name.as_bytes())
                .is_some_and(|spec| self.acl.check(user, spec, &[]).is_ok())
        };
        let permit = Permit {
            get: may("GET"),
            set: may("SET"),
            incr: may("INCR"),
        };
        let now = self.clock.now_ms();
        let mut ctx = self.context(now);
        let reply = script::eval(&mut ctx, args, permit)
            .unwrap_or_else(|e| Reply::Error(e.message().into()));

        // So that the writes are replayed together or not at all.
        if !self.in_exec {
            self.log.wrap_in_transaction();
        }

        self.drain_log();
        reply
    }

    pub(super) fn run_on_data(&mut self, command: Command, args: &[Bytes]) -> Reply {
        let now = self.clock.now_ms();
        let mut ctx = self.context(now);
        let mut reply = command::run(&mut ctx, command, args);

        if command == Command::Connection(ConnectionCmd::Hello)
            && self.primary.is_some()
            && let Reply::Array(fields) = &mut reply
            && let Some(role) = fields.last_mut()
        {
            *role = Reply::Bulk(b"replica".to_vec());
        }
        self.drain_log();
        reply
    }

    fn reset(&mut self, id: ClientId) -> Reply {
        self.unwatch(id);
        self.unsubscribe_all(id);
        let user = self.acl.anonymous().map(String::from);

        if let Some(session) = self.sessions.get_mut(&id) {
            session.transaction = None;
            session.name.clear();
            session.user = user;
        }

        Reply::Simple("RESET")
    }

    fn log_if_slow(&mut self, id: ClientId, spec: &Spec, args: &[Bytes], micros: u64) {
        let threshold = self.config.slower_than;

        if threshold < 0 || micros < threshold as u64 {
            return;
        }

        let session = self.sessions.get(&id);
        let slow = Slow {
            id: 0,
            at: self.clock.now_ms(),
            micros,
            args: stats::summarize(spec.name, args),
            addr: session.map_or(String::new(), |s| s.addr.clone()),
            name: session.map_or(String::new(), |s| s.name.clone()),
        };
        self.stats.add_slow(slow, self.config.slowlog_max);
    }
}

impl Command {
    /// `WATCH` reads keys, so access rules apply to it.
    fn is_watch(self) -> bool {
        self == Command::Transaction(TransactionCmd::Watch)
    }
}
