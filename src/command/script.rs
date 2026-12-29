//! `MQ.EVAL script numkeys key... arg...`: a script in the mq language that
//! reads and writes the keys it names. Experimental.
//!
//! The script sees `KEYS` and `ARGV`, and calls `kv_call(name, [args...])`,
//! or `kv_get`, `kv_set` and `kv_incr` for short. Each call runs the command,
//! so what is logged is the writes, not the script. Writes made before a
//! failure stay.
//!
//! `MQ.SCRIPT LOAD` keeps a script, compiled, for `MQ.EVALSHA` to run by its
//! SHA1. As in Redis, what is kept is gone after a restart and is not sent to
//! replicas.
//!
//! As in Redis's Lua, a dict of one string under `ok` replies as a status, and
//! under `err` as an error.

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::time::Duration;

use mq_lang::{CompiledProgram, HostFnResult, HostFunctionError, RuntimeValue, Shared};

use super::table::{self, Category, Command, PubSubCmd, ServerCmd, Spec};
use super::{Context, Error, Log, Result, parse_int};
use crate::acl::{Acl, Denial};
use crate::db::{Bytes, Db, DbIndex};
use crate::digest;
use crate::resp::Reply;
use crate::sandbox::Sandbox;

/// A script holds up every client, so it gets little time.
const TIMEOUT: Duration = Duration::from_millis(100);
const CALL_DEPTH: u32 = 128;
const MAX_SCRIPT: usize = 4 * 1024;
const MAX_RESULT: usize = 8 * 1024 * 1024;
/// Evaluations before the engine is replaced, as each compile grows it.
const RUNS_PER_ENGINE: usize = 32;
/// Scripts kept at once.
const MAX_KEPT: usize = 1000;
/// Compilations before the engine of the kept scripts is replaced.
const COMPILES_PER_ENGINE: usize = 256;
/// The largest integer an mq number holds exactly.
const MAX_EXACT: i64 = 1 << 53;

/// Where `PUBLISH` from a script goes. The data commands know of no
/// subscribers, so the server lends what does for the length of a script.
pub trait Publisher: Any {
    /// Sends `message`, and tells how many this server reached.
    fn publish(&mut self, channel: &[u8], message: &[u8]) -> usize;
}

/// Who runs a script, and where.
pub struct Runner {
    /// The rules of the user.
    pub acl: Acl,
    /// Its name.
    pub name: String,
    /// The database the script runs in.
    pub db: DbIndex,
}

/// What a script may run: no more than whoever sent it could run directly,
/// as things stand when it starts. The default allows everything.
#[derive(Default)]
pub struct Gate {
    /// The rules of the user running it, `None` for no rules.
    pub user: Option<Runner>,
    /// Why commands that read are refused, if they are.
    pub reads_refused: Option<String>,
    /// Why commands that write are refused, if they are.
    pub writes_refused: Option<String>,
    /// Commands that grow the data are refused past this.
    pub max_memory: Option<NonZeroUsize>,
}

impl Gate {
    /// `denied` is set if it was the user's rules that refused it.
    fn check(
        &self,
        spec: &Spec,
        args: &[Bytes],
        denied: &mut Option<Denial>,
    ) -> std::result::Result<(), String> {
        if let Some(Runner { acl, name, db }) = &self.user {
            acl.check(name, spec, *db, args).map_err(|denial| {
                let message = denial.message.clone();
                *denied = Some(denial);
                message
            })?;
        }

        let refused = match spec.category {
            Category::Read => &self.reads_refused,
            Category::Write => &self.writes_refused,
            _ => &None,
        };

        if let Some(why) = refused {
            return Err(why.clone());
        }

        let over = |limit: NonZeroUsize| crate::memory::used() > limit.get();

        if spec.grows && self.max_memory.is_some_and(over) {
            return Err("OOM command not allowed when used memory > 'maxmemory'.".into());
        }

        Ok(())
    }
}

/// A command that a script ran, for what is told of it afterwards.
pub struct Call {
    /// What was run.
    pub spec: Spec,
    /// Its arguments, the name included.
    pub args: Vec<Bytes>,
    /// What it replied, if it changed anything.
    pub reply: Reply,
    /// Where in the log its changes are.
    pub logged: std::ops::Range<usize>,
    /// Why it did not run, if the user may not run it.
    pub denied: Option<Denial>,
}

/// What the running script works on. mq host functions cannot borrow from
/// their caller, so the data is moved here for the length of one script.
struct Running {
    db: Db,
    log: Log,
    now: u64,
    keys: Vec<Bytes>,
    gate: Gate,
    calls: Vec<Call>,
    publisher: Option<Box<dyn Publisher>>,
}

thread_local! {
    static RUNNING: RefCell<Option<Running>> = const { RefCell::new(None) };
    static ENGINE: RefCell<Option<(Sandbox, usize)>> = const { RefCell::new(None) };
    static KEPT: RefCell<Kept> = RefCell::new(Kept::default());
}

fn value_of(reply: &Reply) -> HostFnResult {
    let items = |items: &[Reply]| {
        let values = items.iter().map(value_of);
        let values = values.collect::<std::result::Result<Vec<_>, _>>()?;
        Ok::<_, HostFunctionError>(RuntimeValue::Array(Shared::new(values)))
    };

    Ok(match reply {
        Reply::Null | Reply::NullArray => RuntimeValue::NONE,
        Reply::Bulk(bytes) | Reply::Double(bytes) | Reply::Verbatim(bytes) => {
            bytes_value(bytes.clone())
        }
        Reply::Int(n) if (-MAX_EXACT..=MAX_EXACT).contains(n) => {
            RuntimeValue::Number((*n as f64).into())
        }
        Reply::Int(n) => bytes_value(n.to_string().into_bytes()),
        Reply::Simple(s) => bytes_value(s.as_bytes().to_vec()),
        Reply::Status(s) => bytes_value(s.as_bytes().to_vec()),
        Reply::Error(message) => return Err(HostFunctionError::new(message.clone())),
        Reply::Array(list) | Reply::Set(list) | Reply::Map(list) => items(list)?,
        Reply::Many(_) | Reply::Push(_) => {
            return Err(HostFunctionError::new("unexpected reply"));
        }
    })
}

/// Text as a string, anything else as bytes.
fn bytes_value(bytes: Vec<u8>) -> RuntimeValue {
    match String::from_utf8(bytes) {
        Ok(s) => RuntimeValue::String(Shared::new(s)),
        Err(e) => RuntimeValue::Bytes(Shared::new(e.into_bytes())),
    }
}

fn argument(value: &RuntimeValue) -> std::result::Result<Bytes, HostFunctionError> {
    Ok(match value {
        RuntimeValue::String(s) => s.as_bytes().to_vec(),
        RuntimeValue::Bytes(b) => b.to_vec(),
        RuntimeValue::Number(_) | RuntimeValue::Boolean(_) => value.to_string().into_bytes(),
        _ => return Err(HostFunctionError::new("expected a string or a number")),
    })
}

/// Whether a script may run `command` at all. What it may touch is what its
/// keys name, so what reaches further is left out.
fn scriptable(command: Command) -> bool {
    matches!(
        command,
        Command::Keys(_)
            | Command::String(_)
            | Command::Hash(_)
            | Command::List(_)
            | Command::Set(_)
            | Command::ZSet(_)
            | Command::Stream(_)
            | Command::Geo(_)
            | Command::Hll(_)
            | Command::Bitmap(_)
            | Command::Inspect(_)
            | Command::Markdown(_)
            | Command::Memory(_)
    )
}

/// What a command that names no key replies, if a script may run it.
fn keyless(running: &mut Running, command: Command, args: &[Bytes]) -> Option<HostFnResult> {
    match command {
        Command::Server(ServerCmd::Time) => {
            let parts = [running.now / 1000, running.now % 1000 * 1000];
            Some(Ok(array(&parts.map(|n| n.to_string().into_bytes()))))
        }
        Command::PubSub(PubSubCmd::Publish) => {
            let Some(publisher) = &mut running.publisher else {
                return Some(Err(HostFunctionError::new("PUBLISH needs a server")));
            };
            let reached = publisher.publish(&args[1], &args[2]);
            // For the subscribers of replicas.
            running.log.verbatim(args);
            Some(Ok(RuntimeValue::Number((reached as f64).into())))
        }
        _ => None,
    }
}

/// Runs the command `args` for the script.
fn call(values: Vec<RuntimeValue>) -> HostFnResult {
    let args = values
        .iter()
        .map(argument)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let refuse = |why: &str| Err(HostFunctionError::new(why.to_string()));
    let Some(spec) = args.first().and_then(|_| table::classify(&args)) else {
        return refuse("unknown command");
    };

    if !spec.accepts(args.len()) {
        return refuse("wrong number of arguments");
    }

    let without_keys = matches!(
        spec.command,
        Command::Server(ServerCmd::Time) | Command::PubSub(PubSubCmd::Publish)
    );

    if !without_keys && (!scriptable(spec.command) || spec.keys(&args).next().is_none()) {
        return refuse(&format!("'{}' cannot be run from a script", spec.name));
    }

    RUNNING.with_borrow_mut(|running| {
        let Some(running) = running.as_mut() else {
            return refuse("no script is running");
        };
        let mut denied = None;

        if let Err(why) = running.gate.check(&spec, &args, &mut denied) {
            if denied.is_some() {
                let from = running.log.commands().len();
                running.calls.push(Call {
                    spec,
                    args,
                    reply: Reply::Null,
                    logged: from..from,
                    denied,
                });
            }

            return refuse(&why);
        }

        if !spec
            .keys(&args)
            .all(|key| running.keys.iter().any(|k| k == key))
        {
            return refuse("the script used a key it did not declare");
        }

        if let Some(value) = keyless(running, spec.command, &args) {
            let to = running.log.commands().len();

            if value.is_ok() {
                running.calls.push(Call {
                    spec,
                    args,
                    reply: Reply::Null,
                    logged: to..to,
                    denied: None,
                });
            }

            return value;
        }

        let from = running.log.commands().len();
        let mut ctx = Context::new(&mut running.db, running.now, &mut running.log);
        ctx.db.lookups.counting = spec.counts_lookups(&args);
        let reply = super::run(&mut ctx, spec.command, &args);
        let logged = from..running.log.commands().len();
        let value = value_of(&reply);
        // Only announcing changes looks at it, and what is read may be large.
        let reply = if logged.is_empty() {
            Reply::Null
        } else {
            reply
        };
        running.calls.push(Call {
            spec,
            args,
            reply,
            logged,
            denied: None,
        });
        value
    })
}

/// `name` followed by `values`, for the short forms.
fn call_short(name: &str, values: &[RuntimeValue]) -> HostFnResult {
    let name = bytes_value(name.as_bytes().to_vec());
    call(
        std::iter::once(name)
            .chain(values.iter().cloned())
            .collect(),
    )
}

fn new_engine() -> Sandbox {
    let mut mq = Sandbox::new();
    let engine = &mut mq.engine;
    engine.set_timeout(TIMEOUT);
    engine.set_max_call_stack_depth(CALL_DEPTH);
    // Typed arguments let the piped value stand in for the key.
    engine.register_fn("kv_call", |name: RuntimeValue, args: RuntimeValue| {
        let RuntimeValue::Array(args) = args else {
            return Err(HostFunctionError::new(
                "kv_call takes a name and an array of arguments",
            ));
        };
        call(std::iter::once(name).chain(args.iter().cloned()).collect())
    });
    engine.register_fn("kv_get", |key: RuntimeValue| call_short("GET", &[key]));
    engine.register_fn("kv_set", |key: RuntimeValue, value: RuntimeValue| {
        call_short("SET", &[key, value])
    });
    engine.register_fn("kv_incr", |key: RuntimeValue| call_short("INCR", &[key]));
    mq
}

fn array(items: &[Bytes]) -> RuntimeValue {
    RuntimeValue::Array(Shared::new(
        items.iter().cloned().map(bytes_value).collect(),
    ))
}

fn reply_of(value: &RuntimeValue, size: &mut usize) -> std::result::Result<Reply, String> {
    let reply = match value {
        RuntimeValue::None => return Ok(Reply::Null),
        RuntimeValue::Boolean(b) => return Ok(Reply::Int((*b).into())),
        RuntimeValue::Array(items) => {
            let items = items.iter().map(|v| reply_of(v, size));
            return Ok(Reply::Array(items.collect::<std::result::Result<_, _>>()?));
        }
        RuntimeValue::Bytes(b) => Reply::Bulk(b.to_vec()),
        RuntimeValue::Dict(entries)
            if let [(name, RuntimeValue::String(text))] =
                entries.iter().collect::<Vec<_>>()[..]
                && matches!(name.to_string().as_str(), "ok" | "err") =>
        {
            let line = text.replace(['\r', '\n'], " ");

            if name.to_string() == "ok" {
                Reply::Status(line)
            } else {
                Reply::Error(line)
            }
        }
        RuntimeValue::Dict(entries) => {
            let mut pairs = Vec::new();

            for (name, value) in entries.iter() {
                pairs.push(reply_of(
                    &RuntimeValue::String(Shared::new(name.to_string())),
                    size,
                )?);
                pairs.push(reply_of(value, size)?);
            }

            return Ok(Reply::Map(pairs));
        }
        other => {
            let text = other.to_string();

            match (other, text.parse::<i64>()) {
                (RuntimeValue::Number(_), Ok(n)) => Reply::Int(n),
                _ => Reply::Bulk(text.into_bytes()),
            }
        }
    };

    match &reply {
        Reply::Bulk(bytes) => *size += bytes.len(),
        Reply::Status(line) | Reply::Error(line) => *size += line.len(),
        _ => {}
    }

    if *size > MAX_RESULT {
        return Err("result exceeds 8 MiB".into());
    }

    Ok(reply)
}

/// The scripts of `MQ.SCRIPT LOAD`, by the hex of their SHA1.
#[derive(Default)]
struct Kept {
    sources: HashMap<String, String>,
    /// Those of them compiled for `engine`.
    compiled: HashMap<String, CompiledProgram>,
    engine: Option<Sandbox>,
    compiles: usize,
}

impl Kept {
    /// The engine and the compiled script kept under `sha`.
    fn program(
        &mut self,
        sha: &str,
    ) -> std::result::Result<(&mut Sandbox, &CompiledProgram), String> {
        let worn = |mq: &Sandbox| mq.has_printed() || self.compiles >= COMPILES_PER_ENGINE;

        if self.engine.as_ref().is_some_and(worn) {
            self.engine = None;
            self.compiled.clear();
            self.compiles = 0;
        }

        let mq = self.engine.get_or_insert_with(new_engine);

        if !self.compiled.contains_key(sha) {
            let source = self.sources.get(sha).ok_or("no such script")?;
            self.compiles += 1;
            let program = mq.engine.compile(source).map_err(|e| e.to_string())?;
            self.compiled.insert(sha.to_string(), program);
        }

        Ok((mq, &self.compiled[sha]))
    }

    /// Keeps `source`, which must compile, and returns its SHA1.
    fn load(&mut self, source: &str) -> std::result::Result<String, String> {
        let sha = hex(&digest::sha1(source.as_bytes()));

        if self.sources.contains_key(&sha) {
            return Ok(sha);
        }

        if self.sources.len() >= MAX_KEPT {
            return Err("too many scripts are kept; MQ.SCRIPT FLUSH drops them".into());
        }

        self.sources.insert(sha.clone(), source.to_string());

        if let Err(why) = self.program(&sha).map(drop) {
            self.sources.remove(&sha);
            return Err(why);
        }

        Ok(sha)
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// What to run.
enum Script<'a> {
    Source(&'a str),
    /// Kept under this SHA1.
    Kept(String),
}

fn define(mq: &Sandbox, keys: &[Bytes], argv: &[Bytes]) -> std::result::Result<(), String> {
    mq.engine
        .define_value("KEYS", array(keys))
        .and_then(|()| mq.engine.define_value("ARGV", array(argv)))
        .map_err(|e| e.to_string())
}

fn evaluate(script: &Script, keys: &[Bytes], argv: &[Bytes]) -> std::result::Result<Reply, String> {
    let input = || std::iter::once(RuntimeValue::NONE);
    let output = match script {
        Script::Source(source) => ENGINE.with_borrow_mut(|slot| {
            if slot
                .as_ref()
                .is_some_and(|(mq, runs)| *runs >= RUNS_PER_ENGINE || mq.has_printed())
            {
                *slot = None;
            }

            let (mq, runs) = slot.get_or_insert_with(|| (new_engine(), 0));
            *runs += 1;
            define(mq, keys, argv)?;
            mq.engine.eval(source, input()).map_err(|e| e.to_string())
        }),
        Script::Kept(sha) => KEPT.with_borrow_mut(|kept| {
            let (mq, program) = kept.program(sha)?;
            define(mq, keys, argv)?;
            mq.engine
                .eval_compiled(program, input())
                .map_err(|e| e.to_string())
        }),
    }?;

    match output.values().first() {
        Some(value) => reply_of(value, &mut 0),
        None => Ok(Reply::Null),
    }
}

/// The script in `text`, if it is one that may be run.
fn source(text: &[u8]) -> std::result::Result<&str, Error> {
    std::str::from_utf8(text)
        .ok()
        .filter(|s| s.len() <= MAX_SCRIPT)
        .ok_or(Error::Other("ERR a script is at most 4 KiB of UTF-8"))
}

/// `MQ.SCRIPT LOAD script | EXISTS sha1... | FLUSH [ASYNC|SYNC]`
pub fn manage(args: &[Bytes]) -> Result {
    let [_, subcommand, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let sha = |arg: &Bytes| String::from_utf8_lossy(arg).to_ascii_lowercase();

    match (subcommand.to_ascii_uppercase().as_slice(), rest) {
        (b"LOAD", [script]) => {
            let script = source(script)?;

            Ok(match KEPT.with_borrow_mut(|kept| kept.load(script)) {
                Ok(sha) => Reply::Bulk(sha.into_bytes()),
                Err(why) => Reply::Error(format!("ERR script: {}", why.replace('\n', " "))),
            })
        }
        (b"EXISTS", [_, ..]) => KEPT.with_borrow(|kept| {
            let found = rest.iter().map(|a| kept.sources.contains_key(&sha(a)));
            Ok(Reply::Array(found.map(|f| Reply::Int(f.into())).collect()))
        }),
        (b"FLUSH", []) => {
            KEPT.take();
            Ok(Reply::ok())
        }
        (b"FLUSH", [mode])
            if mode.eq_ignore_ascii_case(b"ASYNC") || mode.eq_ignore_ascii_case(b"SYNC") =>
        {
            KEPT.take();
            Ok(Reply::ok())
        }
        _ => Err(Error::Other(
            "ERR MQ.SCRIPT takes LOAD script, EXISTS sha1... or FLUSH [ASYNC|SYNC]",
        )),
    }
}

/// Runs `MQ.EVAL` or `MQ.EVALSHA`, whose number of arguments has been checked.
/// `publisher` is given back as it was lent.
pub fn eval(
    ctx: &mut Context,
    args: &[Bytes],
    gate: Gate,
    calls: &mut Vec<Call>,
    publisher: &mut Option<Box<dyn Publisher>>,
) -> Result {
    let [name, script, numkeys, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let numkeys = usize::try_from(parse_int(numkeys)?)
        .ok()
        .filter(|&n| n <= rest.len())
        .ok_or(Error::Other("ERR Number of keys is out of range"))?;
    let script = if name.eq_ignore_ascii_case(b"MQ.EVALSHA") {
        let sha = String::from_utf8_lossy(script).to_ascii_lowercase();

        if !KEPT.with_borrow(|kept| kept.sources.contains_key(&sha)) {
            return Err(Error::Other("NOSCRIPT No matching script."));
        }

        Script::Kept(sha)
    } else {
        Script::Source(source(script)?)
    };
    let (keys, argv) = rest.split_at(numkeys);

    RUNNING.set(Some(Running {
        db: std::mem::take(ctx.db),
        log: std::mem::take(ctx.log),
        now: ctx.now,
        keys: keys.to_vec(),
        gate,
        calls: Vec::new(),
        publisher: publisher.take(),
    }));
    // The data must come back even if the language panics.
    let outcome = std::panic::catch_unwind(|| evaluate(&script, keys, argv));

    if let Some(running) = RUNNING.take() {
        *ctx.db = running.db;
        *ctx.log = running.log;
        *calls = running.calls;
        *publisher = running.publisher;
    }

    Ok(match outcome {
        Ok(Ok(reply)) => reply,
        Ok(Err(message)) => Reply::Error(format!("ERR script: {}", message.replace('\n', " "))),
        Err(_) => {
            ENGINE.set(None);
            KEPT.with_borrow_mut(|kept| {
                kept.engine = None;
                kept.compiled.clear();
                kept.compiles = 0;
            });
            Reply::Error("ERR script failed".into())
        }
    })
}
