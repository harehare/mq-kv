//! `mq-kv cli`: runs commands on a server, one from the command line, each line
//! piped in, or typed at a prompt.
//!
//! It is a client like any other, over the protocol, so it works on a server of
//! this machine or of another.

mod client;
#[cfg(test)]
mod client_tls_tests;
mod format;
mod local;
mod repl;

use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};

use clap::{ArgAction, Parser};
use mq_kv::config_file;
use mq_kv::transport::tls_client_config;

use client::{Client, Server, Value};
use local::Local;

/// Runs commands on a server
///
/// Without a command they are read from a prompt, or from what is piped in.
#[derive(Parser)]
#[command(name = "mq-kv cli", disable_help_flag = true)]
struct Options {
    /// The server's host
    #[arg(short = 'h', long, value_name = "HOST", default_value = "127.0.0.1")]
    host: String,
    /// The server's port
    #[arg(short, long, default_value_t = 6380)]
    port: u16,
    /// The password
    #[arg(
        short = 'a',
        long,
        value_name = "PASSWORD",
        env = "MQKV_PASSWORD",
        hide_env_values = true
    )]
    pass: Option<String>,
    /// The user to log in as, with --pass
    #[arg(long, value_name = "NAME", requires = "pass")]
    user: Option<String>,
    /// The database
    #[arg(short = 'n', long, value_name = "DB")]
    db: Option<u32>,
    /// Speaks RESP3
    #[arg(short = '3')]
    resp3: bool,
    /// Connects over TLS
    #[arg(long, requires = "cacert")]
    tls: bool,
    /// The certificate that signed the server's, in PEM
    #[arg(long, value_name = "FILE", requires = "tls")]
    cacert: Option<PathBuf>,
    /// A certificate to show the server, with --key
    #[arg(long, value_name = "FILE", requires_all = ["tls", "key"])]
    cert: Option<PathBuf>,
    /// The key of --cert
    #[arg(long, value_name = "FILE", requires = "cert")]
    key: Option<PathBuf>,
    /// The name the server's certificate is to be for, if not the host
    #[arg(long, value_name = "NAME", requires = "tls")]
    sni: Option<String>,
    /// Writes replies as they are, which is done anyway when not to a terminal
    #[arg(long)]
    raw: bool,
    /// Starts a server of its own, which stops on leaving
    #[arg(long, conflicts_with_all = ["host", "port", "user", "tls"])]
    local: bool,
    /// The log that the server of --local keeps its data in
    #[arg(long, value_name = "PATH", requires = "local")]
    aof: Option<PathBuf>,
    /// Tells how to use it
    #[arg(long, action = ArgAction::Help)]
    help: Option<bool>,
    /// The command and its arguments
    #[arg(
        value_name = "COMMAND",
        trailing_var_arg = true,
        allow_hyphen_values = true
    )]
    command: Vec<String>,
}

/// Runs it with what follows `cli` on the command line. False if a command got
/// an error for a reply.
pub fn run(args: Vec<String>) -> io::Result<bool> {
    let options = match Options::try_parse_from(std::iter::once("cli".to_string()).chain(args)) {
        Ok(options) => options,
        // Help is not a failure.
        Err(e) if !e.use_stderr() => return e.print().map(|()| true),
        Err(e) => return Err(io::Error::other(e.to_string())),
    };
    let local = options
        .local
        .then(|| Local::start(options.aof.clone()))
        .transpose()?;
    let result = serve(&options, local.as_ref());
    let stopped = local.map_or(Ok(()), Local::stop);
    result.and_then(|ok| stopped.map(|()| ok))
}

/// The server that the options name.
fn server(options: &Options, local: Option<&Local>) -> io::Result<Server> {
    if let Some(local) = local {
        return Ok(Server {
            addr: local.addr.clone(),
            tls: None,
            login: Some(vec![local.password.clone()]),
            resp3: options.resp3,
        });
    }

    let tls = match &options.cacert {
        Some(ca) => {
            let identity: Option<(&Path, &Path)> =
                options.cert.as_deref().zip(options.key.as_deref());
            let name = options.sni.as_ref().unwrap_or(&options.host).clone();
            Some((tls_client_config(ca, identity)?, name))
        }
        None => None,
    };
    let login = options.pass.clone();
    Ok(Server {
        addr: address(&options.host, options.port),
        tls,
        login: login.map(|pass| options.user.clone().into_iter().chain([pass]).collect()),
        resp3: options.resp3,
    })
}

fn serve(options: &Options, local: Option<&Local>) -> io::Result<bool> {
    let mut client = Client::connect(server(options, local)?)?;

    if let Some(db) = options.db
        && let Value::Error(e) = client.call(&["SELECT", &db.to_string()])?
    {
        return Err(io::Error::other(e));
    }

    let terminal = io::stdout().is_terminal();
    let raw = options.raw || !terminal;
    let mut out = io::stdout().lock();

    if !options.command.is_empty() {
        let args: Vec<&str> = options.command.iter().map(String::as_str).collect();
        return execute(&mut client, &args, raw, &mut out);
    }

    if io::stdin().is_terminal() {
        drop(out);
        repl::run(&mut client, raw)?;
        return Ok(true);
    }

    let mut ok = true;

    for line in io::stdin().lock().lines() {
        ok &= run_line(&mut client, &line?, raw, &mut out)?;
    }

    Ok(ok)
}

/// `host:port`, with the brackets an IPv6 address needs.
fn address(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Runs a line as it was typed or piped in.
fn run_line(client: &mut Client, line: &str, raw: bool, out: &mut impl Write) -> io::Result<bool> {
    let Some(words) = config_file::words(line) else {
        eprintln!("mq-kv: unbalanced quotes");
        return Ok(false);
    };
    let args: Vec<&str> = words.iter().map(String::as_str).collect();

    if args.is_empty() {
        return Ok(true);
    }

    execute(client, &args, raw, out)
}

/// Runs a command and writes what it replies. False for an error.
fn execute(
    client: &mut Client,
    args: &[&str],
    raw: bool,
    out: &mut impl Write,
) -> io::Result<bool> {
    let name = args[0];
    let is = |other: &str| name.eq_ignore_ascii_case(other);

    let streams = ["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "MONITOR"]
        .iter()
        .any(|other| is(other));
    let mut reply = match client.call(args) {
        // It closes instead of replying.
        Err(e) if is("SHUTDOWN") && e.kind() == io::ErrorKind::UnexpectedEof => return Ok(true),
        reply => reply?,
    };

    for pushed in client.take_pushed() {
        format::write(&pushed, args, raw, out)?;
    }

    loop {
        let ok = !matches!(reply, Value::Error(_));
        format::write(&reply, args, raw, out)?;
        out.flush()?;

        if !streams || !ok {
            return Ok(ok);
        }

        // Until Ctrl+C ends the process.
        reply = client.receive()?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Options {
        Options::try_parse_from([&["cli"], args].concat()).unwrap()
    }

    #[test]
    fn options_come_before_the_command() {
        let options = parse(&[
            "-h", "::1", "-p", "7000", "-n", "2", "ZRANGE", "k", "0", "-1",
        ]);
        assert_eq!(address(&options.host, options.port), "[::1]:7000");
        assert_eq!(options.db, Some(2));
        assert_eq!(options.command, ["ZRANGE", "k", "0", "-1"]);
    }
}
