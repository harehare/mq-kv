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

use std::io::{self, BufRead, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};

use clap::{ArgAction, Parser};
use mq_kv::config_file;
use mq_kv::transport::{tls_client_config, tls_client_config_of_system};

use client::{Client, Server, Value, address};
use local::Local;

/// Runs commands on a server
///
/// Without a command they are read from a prompt, or from what is piped in.
#[derive(Parser)]
#[command(disable_help_flag = true)]
pub struct Options {
    /// The server's host
    #[arg(short = 'h', long, value_name = "HOST", default_value = "127.0.0.1")]
    host: String,
    /// The server's port
    #[arg(short, long, default_value_t = 6380)]
    port: u16,
    /// A socket file of the server, in place of the host and port
    #[arg(short, long, value_name = "PATH", conflicts_with_all = ["host", "port", "tls", "cluster"])]
    socket: Option<PathBuf>,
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
    /// Follows the redirections of a cluster
    #[arg(short, long)]
    cluster: bool,
    /// Speaks RESP3
    #[arg(short = '3')]
    resp3: bool,
    /// Connects over TLS
    #[arg(long)]
    tls: bool,
    /// The certificate that signed the server's, in PEM; those of the system
    /// are trusted without one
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
    #[arg(long, conflicts_with_all = ["host", "port", "user", "tls", "socket"])]
    local: bool,
    /// The log that the server of --local keeps its data in
    #[arg(long, value_name = "PATH", requires = "local")]
    aof: Option<PathBuf>,
    /// Tells how to use it
    #[arg(long, action = ArgAction::Help)]
    help: Option<bool>,
    /// Reads the last argument from standard input, as it is
    #[arg(short = 'x', requires = "command")]
    from_stdin: bool,
    /// The command and its arguments
    #[arg(
        value_name = "COMMAND",
        trailing_var_arg = true,
        allow_hyphen_values = true
    )]
    command: Vec<String>,
}

/// Runs it. False if a command got an error for a reply.
pub fn run(options: &Options) -> io::Result<bool> {
    let local = options
        .local
        .then(|| Local::start(options.aof.clone()))
        .transpose()?;
    let result = serve(options, local.as_ref());
    let stopped = local.map_or(Ok(()), Local::stop);
    result.and_then(|ok| stopped.map(|()| ok))
}

/// The server that the options name.
fn server(options: &Options, local: Option<&Local>) -> io::Result<Server> {
    if let Some(local) = local {
        return Ok(Server {
            addr: local.addr.clone(),
            socket: None,
            tls: None,
            login: Some(vec![local.password.clone()]),
            resp3: options.resp3,
            follow: options.cluster,
        });
    }

    let tls = if options.tls {
        let identity: Option<(&Path, &Path)> = options.cert.as_deref().zip(options.key.as_deref());
        let config = match &options.cacert {
            Some(ca) => tls_client_config(ca, identity)?,
            None => tls_client_config_of_system(identity)?,
        };
        Some((config, options.sni.clone()))
    } else {
        None
    };
    let login = options.pass.clone();
    let addr = match &options.socket {
        Some(path) => path.display().to_string(),
        None => address(&options.host, &options.port.to_string()),
    };
    Ok(Server {
        addr,
        socket: options.socket.clone(),
        tls,
        login: login.map(|pass| options.user.clone().into_iter().chain([pass]).collect()),
        resp3: options.resp3,
        follow: options.cluster,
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
        let command = options.command.iter();
        let mut args: Vec<Vec<u8>> = command.map(|a| a.clone().into_bytes()).collect();

        if options.from_stdin {
            let mut last = Vec::new();
            io::stdin().lock().read_to_end(&mut last)?;
            args.push(last);
        }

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

/// Runs a line as it was typed or piped in.
fn run_line(client: &mut Client, line: &str, raw: bool, out: &mut impl Write) -> io::Result<bool> {
    let Some(words) = config_file::byte_words(line) else {
        eprintln!("mq-kv: unbalanced quotes");
        return Ok(false);
    };
    if words.is_empty() {
        return Ok(true);
    }

    execute(client, &words, raw, out)
}

/// Runs a command and writes what it replies. False for an error.
fn execute(
    client: &mut Client,
    args: &[Vec<u8>],
    raw: bool,
    out: &mut impl Write,
) -> io::Result<bool> {
    let name = &args[0];
    let is = |other: &str| name.eq_ignore_ascii_case(other.as_bytes());

    let streams = ["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "MONITOR"]
        .iter()
        .any(|other| is(other));
    let mut reply = match client.call(args) {
        // It closes instead of replying.
        Err(e) if is("SHUTDOWN") && e.kind() == io::ErrorKind::UnexpectedEof => return Ok(true),
        reply => reply?,
    };

    for pushed in client.take_pushed() {
        format::write(&pushed, name, raw, out)?;
    }

    loop {
        let ok = !matches!(reply, Value::Error(_));
        format::write(&reply, name, raw, out)?;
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
        assert_eq!(
            address(&options.host, &options.port.to_string()),
            "[::1]:7000"
        );
        assert_eq!(options.db, Some(2));
        assert_eq!(options.command, ["ZRANGE", "k", "0", "-1"]);
    }
}
