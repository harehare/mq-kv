//! Runs typed commands on databases in memory, and shows their replies.

use std::fmt::Write as _;
use std::time::Duration;

use mq_kv::command::table::{self, Category, Command, ConnectionCmd, Spec};
use mq_kv::command::{Log, catalog, run_in, unknown, wrong_arity};
use mq_kv::resp::BulkLimit;
use mq_kv::db::{Databases, DbIndex, now_ms};
use mq_kv::resp::{Args, Reply};

/// What came of a command.
pub struct Outcome {
    /// The reply, as `redis-cli` shows it.
    pub text: String,
    /// Whether it is an error.
    pub failed: bool,
}

impl Outcome {
    fn of(reply: &Reply) -> Self {
        let mut text = String::new();
        show(reply, "", &mut text);
        Self {
            text,
            failed: matches!(reply, Reply::Error(_)),
        }
    }

    fn error(message: impl Into<String>) -> Self {
        Self::of(&Reply::Error(message.into()))
    }
}

/// The databases and which of them is in use.
#[derive(Default)]
pub struct Shell {
    dbs: Databases,
    at: DbIndex,
    log: Log,
}

impl Shell {
    /// The number of the database that commands run in.
    pub fn database(&self) -> u8 {
        (0..)
            .take_while(|&n| DbIndex::new(i64::from(n)).is_some())
            .find(|&n| DbIndex::new(i64::from(n)) == Some(self.at))
            .unwrap_or_default()
    }

    /// The type and name of each key in use, by name, `limit` of them at most.
    pub fn keys(&mut self, limit: usize) -> Vec<(&'static str, String)> {
        let db = &mut self.dbs[self.at];
        db.expire_cycle(now_ms(), Duration::from_millis(5));
        let mut keys: Vec<(&'static str, String)> = db
            .dict
            .iter()
            .filter_map(|(key, object)| {
                // One that is not text could not be typed again.
                let name = std::str::from_utf8(key).ok()?;
                Some((object.value.kind().name(), name.to_string()))
            })
            .collect();
        keys.sort_by(|a, b| a.1.cmp(&b.1));
        keys.truncate(limit);
        keys
    }

    /// Runs one command.
    pub fn run(&mut self, line: &str) -> Outcome {
        let args = match arguments(line) {
            Ok(args) => args,
            Err(why) => return Outcome::error(why),
        };

        let Some(name) = args.first() else {
            return Outcome {
                text: String::new(),
                failed: false,
            };
        };
        let Some(spec) = table::classify(&args) else {
            return Outcome::of(&unknown(name));
        };

        if !spec.accepts(args.len()) {
            return Outcome::of(&wrong_arity(&spec));
        }

        if spec.command == Command::Connection(ConnectionCmd::Select) {
            return match args.get(1).and_then(|n| DbIndex::parse(n)) {
                Some(at) => {
                    self.at = at;
                    Outcome::of(&Reply::Simple("OK"))
                }
                None => Outcome::error("ERR DB index is out of range"),
            };
        }

        if !runs_here(&spec) {
            return Outcome::error(format!(
                "ERR {} needs a server, which the playground does not have",
                spec.name
            ));
        }

        // The server does this between commands.
        let now = now_ms();
        self.dbs[self.at].expire_cycle(now, Duration::from_millis(5));
        // A tab has less to spare than a server.
        if let Some(longest) = BulkLimit::new(64 * 1024 * 1024) {
            self.dbs[self.at].max_bulk = longest;
        }
        let reply = run_in(
            &mut self.dbs,
            self.at,
            now,
            &mut self.log,
            spec.command,
            &args,
        );
        Outcome::of(&reply)
    }
}

/// Whether a command works without a server.
fn runs_here(spec: &Spec) -> bool {
    matches!(
        spec.category,
        Category::Read | Category::Write | Category::Connection
    ) && !matches!(
        spec.command,
        Command::Server(_)
            | Command::PubSub(_)
            | Command::Transaction(_)
            | Command::Connection(
                ConnectionCmd::Auth
                    | ConnectionCmd::Quit
                    | ConnectionCmd::Reset
                    | ConnectionCmd::Cluster
                    | ConnectionCmd::Asking
            )
    )
}

/// The name, arguments and summary of each command that works here.
pub fn commands() -> impl Iterator<Item = (&'static str, String, &'static str)> {
    catalog().filter(|(name, ..)| {
        let words: Vec<Vec<u8>> = name.split(' ').map(|w| w.as_bytes().to_vec()).collect();
        table::classify(&words).is_some_and(|spec| runs_here(&spec))
    })
}

/// The commands in `text`: one a line, but that quotes may span lines. Blank
/// lines and those beginning with `#` are left out.
pub fn split_commands(text: &str) -> Vec<String> {
    let mut commands = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;

    for line in text.lines() {
        if quote.is_none() {
            let start = line.trim_start();

            if start.is_empty() || start.starts_with('#') {
                continue;
            }
        }

        for c in line.chars() {
            match (quote, c) {
                _ if escaped => escaped = false,
                (Some(_), '\\') => escaped = true,
                (Some(q), c) if c == q => quote = None,
                (None, '"' | '\'') => quote = Some(c),
                _ => {}
            }
        }

        current.push_str(line);

        if quote.is_some() {
            current.push('\n');
            escaped = false;
        } else {
            commands.push(std::mem::take(&mut current));
        }
    }

    // One with an open quote, for `run` to say so.
    if !current.is_empty() {
        commands.push(current);
    }

    commands
}

/// Splits a command into its arguments as `redis-cli` does: at spaces, with
/// `"..."` taking escapes and `'...'` taking all as it is but `\'`.
fn arguments(line: &str) -> Result<Args, &'static str> {
    const UNBALANCED: &str = "ERR unbalanced quotes";
    let mut args = Vec::new();
    let mut bytes = line.bytes().peekable();

    loop {
        while bytes.next_if(u8::is_ascii_whitespace).is_some() {}

        if bytes.peek().is_none() {
            return Ok(args);
        }

        let mut arg = Vec::new();

        while let Some(byte) = bytes.next_if(|b| !b.is_ascii_whitespace()) {
            match byte {
                b'"' => loop {
                    match bytes.next().ok_or(UNBALANCED)? {
                        b'"' => break,
                        b'\\' => match bytes.next().ok_or(UNBALANCED)? {
                            b'n' => arg.push(b'\n'),
                            b'r' => arg.push(b'\r'),
                            b't' => arg.push(b'\t'),
                            b'x' => {
                                let mut digit = || {
                                    let next = bytes.next().ok_or(UNBALANCED)?;
                                    char::from(next)
                                        .to_digit(16)
                                        .ok_or("ERR invalid \\x escape")
                                };
                                let (high, low) = (digit()?, digit()?);
                                arg.push((high * 16 + low) as u8);
                            }
                            other => arg.push(other),
                        },
                        other => arg.push(other),
                    }
                },
                b'\'' => loop {
                    match bytes.next().ok_or(UNBALANCED)? {
                        b'\'' => break,
                        b'\\' if bytes.next_if_eq(&b'\'').is_some() => arg.push(b'\''),
                        other => arg.push(other),
                    }
                },
                other => arg.push(other),
            }
        }

        args.push(arg);
    }
}

/// Text in quotes as it is, lines and all; what is not text as `\xHH`.
fn quoted(bytes: &[u8], out: &mut String) {
    out.push('"');

    for chunk in bytes.utf8_chunks() {
        for c in chunk.valid().chars() {
            match c {
                '"' | '\\' => {
                    out.push('\\');
                    out.push(c);
                }
                '\n' | '\t' => out.push(c),
                '\r' => out.push_str("\\r"),
                c if c.is_control() => {
                    let _ = write!(out, "\\x{:02x}", u32::from(c));
                }
                c => out.push(c),
            }
        }

        for byte in chunk.invalid() {
            let _ = write!(out, "\\x{byte:02x}");
        }
    }

    out.push('"');
}

/// Writes `reply`, whose further lines begin with `indent`.
fn show(reply: &Reply, indent: &str, out: &mut String) {
    match reply {
        Reply::Simple(s) => out.push_str(s),
        Reply::Status(s) => out.push_str(s),
        Reply::Error(e) => {
            let _ = write!(out, "(error) {e}");
        }
        Reply::Int(n) => {
            let _ = write!(out, "(integer) {n}");
        }
        Reply::Bulk(b) => quoted(b, out),
        Reply::Verbatim(b) => out.push_str(&String::from_utf8_lossy(b)),
        Reply::Double(d) => {
            let _ = write!(out, "(double) {}", String::from_utf8_lossy(d));
        }
        Reply::Null | Reply::NullArray => out.push_str("(nil)"),
        Reply::Array(items)
        | Reply::Set(items)
        | Reply::Push(items)
        | Reply::Many(items)
        | Reply::Map(items) => {
            if items.is_empty() {
                out.push_str("(empty)");
                return;
            }

            let width = items.len().to_string().len();

            for (n, item) in items.iter().enumerate() {
                if n > 0 {
                    out.push('\n');
                    out.push_str(indent);
                }

                let _ = write!(out, "{:>width$}) ", n + 1);
                show(item, &format!("{indent}{:width$}  ", ""), out);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(shell: &mut Shell, line: &str) -> String {
        shell.run(line).text
    }

    #[test]
    fn a_line_is_split_as_redis_cli_does() {
        let split = |line| {
            let args = arguments(line).unwrap();
            args.into_iter()
                .map(|a| String::from_utf8(a).unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(split("  set  k   v "), ["set", "k", "v"]);
        assert_eq!(split(r#"SET k "a b\n\x41\"""#), ["SET", "k", "a b\nA\""]);
        assert_eq!(split(r"SET k 'a \n \' b'"), ["SET", "k", r"a \n ' b"]);
        assert_eq!(split(r#"SET "" x"#), ["SET", "", "x"]);
        assert!(arguments("SET k \"open").is_err());
    }

    #[test]
    fn quotes_may_span_lines_and_comments_are_left_out() {
        let text = "# first\nSET k \"# not one\n\nthird\"\n\nGET k";
        assert_eq!(
            split_commands(text),
            ["SET k \"# not one\n\nthird\"", "GET k"]
        );
    }

    #[test]
    fn data_commands_run_and_reply_as_redis_cli_shows_them() {
        let mut shell = Shell::default();
        assert_eq!(run(&mut shell, "SET name 値"), "OK");
        assert_eq!(run(&mut shell, "GET name"), "\"値\"");
        assert_eq!(run(&mut shell, "INCR n"), "(integer) 1");
        assert_eq!(run(&mut shell, "GET nothing"), "(nil)");
        assert_eq!(run(&mut shell, "RPUSH l a b"), "(integer) 2");
        assert_eq!(run(&mut shell, "LRANGE l 0 -1"), "1) \"a\"\n2) \"b\"");
        assert_eq!(run(&mut shell, "SELECT 3"), "OK");
        assert_eq!(shell.database(), 3);
        assert_eq!(run(&mut shell, "DBSIZE"), "(integer) 0");
        assert!(run(&mut shell, "SHUTDOWN").contains("needs a server"));
        assert!(run(&mut shell, "SUBSCRIBE c").contains("needs a server"));
        assert!(run(&mut shell, "NOPE").starts_with("(error) ERR unknown command"));
        assert!(run(&mut shell, "GET").starts_with("(error) ERR wrong number"));
    }

    #[test]
    fn keys_are_listed_with_their_types() {
        let mut shell = Shell::default();
        run(&mut shell, "RPUSH b x");
        run(&mut shell, "SET a 1");
        run(&mut shell, "MD.SET c \"# t\"");
        let keys = shell.keys(2);
        assert_eq!(
            keys,
            [("string", "a".to_string()), ("list", "b".to_string())]
        );
        assert_eq!(shell.keys(9)[2].0, "markdown");
    }

    #[test]
    fn a_script_runs() {
        let mut shell = Shell::default();
        let reply = run(&mut shell, "MQ.EVAL '\"a\" + \"b\"' 0");
        assert_eq!(reply, "\"ab\"");
    }

    #[test]
    fn no_command_offered_needs_a_server() {
        let mut shell = Shell::default();
        let mut names = Vec::new();

        for (name, ..) in commands() {
            let reply = run(&mut shell, name);
            assert!(!reply.contains("needs a server"), "{name}: {reply}");
            assert!(!reply.contains("not allowed here"), "{name}: {reply}");
            assert!(
                !reply.starts_with("(error) ERR unknown command '"),
                "{name}: {reply}"
            );
            names.push(name);
        }

        for name in ["SET", "SELECT", "XGROUP CREATE", "MD.QUERY", "MQ.EVAL"] {
            assert!(names.contains(&name), "{name}");
        }

        for name in ["SHUTDOWN", "SUBSCRIBE", "MULTI"] {
            assert!(!names.contains(&name), "{name}");
        }
    }

    #[test]
    fn markdown_is_queried() {
        let mut shell = Shell::default();
        assert_eq!(run(&mut shell, "MD.SET doc \"# Title\n\ntext\""), "OK");
        let found = run(&mut shell, "MD.QUERY doc .h1");
        assert!(found.contains("# Title"), "{found}");
    }
}
