//! `MQ.EVAL script numkeys key... arg...`: a script in the mq language that
//! reads and writes the keys it names. Experimental.
//!
//! The script sees `KEYS` and `ARGV`, and calls `kv_get`, `kv_set` and
//! `kv_incr`. Each call runs the matching command, so what is logged is the
//! writes, not the script. Writes made before a failure stay.

use std::cell::RefCell;
use std::time::Duration;

use mq_lang::{DefaultEngine, HostFnResult, HostFunctionError, RuntimeValue, Shared};

use super::table::{self, StringCmd};
use super::{Context, Error, Log, Result, parse_int};
use crate::db::{Bytes, Db};
use crate::resp::Reply;

/// A script holds up every client, so it gets little time.
const TIMEOUT: Duration = Duration::from_millis(100);
const CALL_DEPTH: u32 = 128;
const MAX_SCRIPT: usize = 4 * 1024;
const MAX_RESULT: usize = 8 * 1024 * 1024;
/// Evaluations before the engine is replaced, as each compile grows it.
const RUNS_PER_ENGINE: usize = 32;
/// The largest integer an mq number holds exactly.
const MAX_EXACT: i64 = 1 << 53;

/// Which commands the caller may run from a script.
#[derive(Debug, Clone, Copy)]
pub struct Permit {
    /// `kv_get`
    pub get: bool,
    /// `kv_set`
    pub set: bool,
    /// `kv_incr`
    pub incr: bool,
}

impl Permit {
    /// Everything.
    pub const ALL: Self = Self {
        get: true,
        set: true,
        incr: true,
    };
}

/// What the running script works on. mq host functions cannot borrow from
/// their caller, so the data is moved here for the length of one script.
struct Running {
    db: Db,
    log: Log,
    now: u64,
    keys: Vec<Bytes>,
    permit: Permit,
}

thread_local! {
    static RUNNING: RefCell<Option<Running>> = const { RefCell::new(None) };
    static ENGINE: RefCell<Option<(DefaultEngine, usize)>> = const { RefCell::new(None) };
}

fn value_of(reply: Reply) -> HostFnResult {
    Ok(match reply {
        Reply::Null => RuntimeValue::NONE,
        Reply::Bulk(bytes) => bytes_value(bytes),
        Reply::Int(n) if (-MAX_EXACT..=MAX_EXACT).contains(&n) => {
            RuntimeValue::Number((n as f64).into())
        }
        Reply::Int(n) => bytes_value(n.to_string().into_bytes()),
        Reply::Simple(s) => bytes_value(s.as_bytes().to_vec()),
        Reply::Error(message) => return Err(HostFunctionError::new(message)),
        _ => return Err(HostFunctionError::new("unexpected reply")),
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

/// Runs `name key [value]` for the script.
fn call(name: &str, command: StringCmd, values: &[RuntimeValue], wanted: usize) -> HostFnResult {
    if values.len() != wanted {
        return Err(HostFunctionError::new(format!(
            "expected {wanted} arguments, got {}",
            values.len()
        )));
    }

    let mut args = vec![name.as_bytes().to_vec()];

    for value in values {
        args.push(argument(value)?);
    }

    RUNNING.with_borrow_mut(|running| {
        let running = running
            .as_mut()
            .ok_or_else(|| HostFunctionError::new("no script is running"))?;
        let allowed = match command {
            StringCmd::Get => running.permit.get,
            StringCmd::Set => running.permit.set,
            _ => running.permit.incr,
        };

        if !allowed {
            return Err(HostFunctionError::new(format!(
                "NOPERM no permissions to run the '{}' command",
                name.to_lowercase()
            )));
        }

        if !running.keys.contains(&args[1]) {
            return Err(HostFunctionError::new(
                "the script used a key it did not declare",
            ));
        }

        let mut ctx = Context::new(&mut running.db, running.now, &mut running.log);
        value_of(super::run(&mut ctx, table::Command::String(command), &args))
    })
}

fn new_engine() -> DefaultEngine {
    let mut engine = DefaultEngine::default();
    engine.load_builtin_module();
    engine.set_timeout(TIMEOUT);
    engine.set_max_call_stack_depth(CALL_DEPTH);
    engine.register_fn("kv_get", |v: &[RuntimeValue]| {
        call("GET", StringCmd::Get, v, 1)
    });
    engine.register_fn("kv_set", |v: &[RuntimeValue]| {
        call("SET", StringCmd::Set, v, 2)
    });
    engine.register_fn("kv_incr", |v: &[RuntimeValue]| {
        call("INCR", StringCmd::Incr, v, 1)
    });
    engine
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
        other => {
            let text = other.to_string();

            match (other, text.parse::<i64>()) {
                (RuntimeValue::Number(_), Ok(n)) => Reply::Int(n),
                _ => Reply::Bulk(text.into_bytes()),
            }
        }
    };

    if let Reply::Bulk(bytes) = &reply {
        *size += bytes.len();
    }

    if *size > MAX_RESULT {
        return Err("result exceeds 8 MiB".into());
    }

    Ok(reply)
}

fn evaluate(script: &str, keys: &[Bytes], argv: &[Bytes]) -> std::result::Result<Reply, String> {
    ENGINE.with_borrow_mut(|slot| {
        if slot
            .as_ref()
            .is_some_and(|(_, runs)| *runs >= RUNS_PER_ENGINE)
        {
            *slot = None;
        }

        let (engine, runs) = slot.get_or_insert_with(|| (new_engine(), 0));
        *runs += 1;
        engine
            .define_value("KEYS", array(keys))
            .and_then(|()| engine.define_value("ARGV", array(argv)))
            .map_err(|e| e.to_string())?;
        let output = engine
            .eval(script, std::iter::once(RuntimeValue::NONE))
            .map_err(|e| e.to_string())?;

        match output.values().first() {
            Some(value) => reply_of(value, &mut 0),
            None => Ok(Reply::Null),
        }
    })
}

/// Runs `MQ.EVAL`, whose number of arguments has been checked.
pub fn eval(ctx: &mut Context, args: &[Bytes], permit: Permit) -> Result {
    let [_, script, numkeys, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let numkeys = usize::try_from(parse_int(numkeys)?)
        .ok()
        .filter(|&n| n <= rest.len())
        .ok_or(Error::Other("ERR Number of keys is out of range"))?;
    let script = std::str::from_utf8(script)
        .ok()
        .filter(|s| s.len() <= MAX_SCRIPT)
        .ok_or(Error::Other("ERR a script is at most 4 KiB of UTF-8"))?;
    let (keys, argv) = rest.split_at(numkeys);

    RUNNING.set(Some(Running {
        db: std::mem::take(ctx.db),
        log: std::mem::take(ctx.log),
        now: ctx.now,
        keys: keys.to_vec(),
        permit,
    }));
    // The data must come back even if the language panics.
    let outcome = std::panic::catch_unwind(|| evaluate(script, keys, argv));

    if let Some(running) = RUNNING.take() {
        *ctx.db = running.db;
        *ctx.log = running.log;
    }

    Ok(match outcome {
        Ok(Ok(reply)) => reply,
        Ok(Err(message)) => Reply::Error(format!("ERR script: {}", message.replace('\n', " "))),
        Err(_) => {
            ENGINE.set(None);
            Reply::Error("ERR script failed".into())
        }
    })
}
