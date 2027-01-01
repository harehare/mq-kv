//! The commands that reach past one database. Every other command is given the
//! one it works on and knows of no more.

use super::keys::{self, CopyArgs};
use super::table::{Category, Command, ConnectionCmd, KeyCmd, Spec};
use super::{Context, Error, Log, Result, run};
use crate::db::{Bytes, Databases, DbIndex, DbSet, Freeing};
use crate::resp::Reply;

/// Runs a command for a client that is in the database `at`. The number of
/// arguments has been checked.
// Inlined, with the rare ones kept apart: a call of its own around `run`, which
// every command takes, costs a few percent of a `SET`.
#[inline(always)]
pub fn run_in(
    dbs: &mut Databases,
    at: DbIndex,
    now: u64,
    log: &mut Log,
    command: Command,
    args: &[Bytes],
) -> Reply {
    log.set_db(at);

    match command {
        Command::Keys(
            across @ (KeyCmd::Flushall | KeyCmd::Swapdb | KeyCmd::Move | KeyCmd::Copy),
        ) => run_across(dbs, at, now, log, across, args),
        _ => run(&mut Context::new(&mut dbs[at], now, log), command, args),
    }
}

/// The commands that reach beyond the database they are run in.
#[inline(never)]
fn run_across(
    dbs: &mut Databases,
    at: DbIndex,
    now: u64,
    log: &mut Log,
    command: KeyCmd,
    args: &[Bytes],
) -> Reply {
    let result = match command {
        KeyCmd::Flushall => {
            super::check_flush(args).map(|freeing| flush_all(dbs, freeing, log, args))
        }
        KeyCmd::Swapdb => swap(dbs, log, args),
        KeyCmd::Move => move_key(dbs, at, now, log, args),
        _ => copy(dbs, at, now, log, args),
    };

    result.unwrap_or_else(|e| Reply::Error(e.message().into()))
}

fn flush_all(dbs: &mut Databases, freeing: Freeing, log: &mut Log, args: &[Bytes]) -> Reply {
    dbs.clear(freeing);
    // Of no database in particular.
    log.set_db(DbIndex::FIRST);
    log.verbatim(args);
    Reply::ok()
}

fn swap(dbs: &mut Databases, log: &mut Log, args: &[Bytes]) -> Result {
    let [_, a, b] = args else {
        return Err(Error::Arity);
    };
    let a = DbIndex::parse(a).ok_or(Error::Other("ERR invalid first DB index"))?;
    let b = DbIndex::parse(b).ok_or(Error::Other("ERR invalid second DB index"))?;

    if a != b {
        dbs.swap(a, b);
        log.set_db(DbIndex::FIRST);
        log.verbatim(args);
    }

    Ok(Reply::ok())
}

/// The database numbered by `arg`.
fn database(arg: &[u8]) -> std::result::Result<DbIndex, Error> {
    let n = super::parse_int(arg)?;
    DbIndex::new(n).ok_or(Error::Other("ERR DB index is out of range"))
}

/// Removes `key` of `db` if its time has passed, logging that there.
fn expire(dbs: &mut Databases, db: DbIndex, now: u64, log: &mut Log, key: &[u8]) {
    log.set_db(db);
    Context::new(&mut dbs[db], now, log).expire_if_due(key);
}

/// `MOVE key db [REPLACE]`
fn move_key(dbs: &mut Databases, at: DbIndex, now: u64, log: &mut Log, args: &[Bytes]) -> Result {
    let [_, key, to, options @ ..] = args else {
        return Err(Error::Arity);
    };
    let replace = match options {
        [] => false,
        [word] if word.eq_ignore_ascii_case(b"REPLACE") => true,
        _ => return Err(Error::Syntax),
    };
    let to = database(to)?;

    if to == at {
        return Err(Error::Other(
            "ERR source and destination objects are the same",
        ));
    }

    expire(dbs, to, now, log, key);
    expire(dbs, at, now, log, key);

    if !replace && dbs[to].value(key).is_some() {
        return Ok(Reply::Int(0));
    }

    let expiry = dbs[at].expiry(key);
    let Some(value) = dbs[at].remove(key) else {
        return Ok(Reply::Int(0));
    };
    dbs[to].set_until(key, value, expiry, now);

    log.verbatim(args);
    Ok(Reply::Int(1))
}

/// The databases that a command sent in database `at` reads or changes.
pub fn reached(spec: &Spec, at: DbIndex, args: &[Bytes]) -> DbSet {
    let here = DbSet::NONE.with(at);
    // One that is no database is refused when the command runs.
    let named = |from: usize, many: usize| {
        let names = args.iter().skip(from).take(many);
        names.filter_map(|n| DbIndex::parse(n)).collect::<DbSet>()
    };

    match spec.command {
        Command::Connection(ConnectionCmd::Select) => named(1, 1),
        Command::Keys(KeyCmd::Swapdb) => named(1, 2),
        Command::Keys(KeyCmd::Flushall) => DbSet::ALL,
        Command::Keys(KeyCmd::Move) => named(2, 1).with(at),
        // Each `DB` there is, whichever of them the command goes by.
        Command::Keys(KeyCmd::Copy) => args
            .get(3..)
            .unwrap_or_default()
            .windows(2)
            .filter(|pair| pair[0].eq_ignore_ascii_case(b"DB"))
            .filter_map(|pair| DbIndex::parse(&pair[1]))
            .fold(here, DbSet::with),
        _ if matches!(spec.category, Category::Read | Category::Write) => here,
        _ => DbSet::NONE,
    }
}

/// `COPY source destination [DB db] [REPLACE]`
fn copy(dbs: &mut Databases, at: DbIndex, now: u64, log: &mut Log, args: &[Bytes]) -> Result {
    let wanted = CopyArgs::parse(args)?;
    let to = wanted.db.unwrap_or(at);

    if to == at && wanted.from == wanted.to {
        return Err(Error::Other(
            "ERR source and destination objects are the same",
        ));
    }

    expire(dbs, to, now, log, wanted.to);
    expire(dbs, at, now, log, wanted.from);

    if !wanted.replace && dbs[to].value(wanted.to).is_some() {
        return Ok(Reply::Int(0));
    }

    let value = dbs[at].value(wanted.from).cloned();
    dbs[at].lookups.note(value.is_some());

    if value.is_none() && dbs[at].lookups.counting {
        dbs[at].heard.note(crate::db::Came::Missed, wanted.from);
    }

    let Some(value) = value else {
        return Ok(Reply::Int(0));
    };
    let expiry = dbs[at].expiry(wanted.from);
    keys::put(&mut dbs[to], wanted.to, value, expiry, now);
    log.verbatim(args);
    Ok(Reply::Int(1))
}
