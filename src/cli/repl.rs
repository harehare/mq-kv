//! The prompt: a logo, line editing with history, and completion of command
//! names.

use std::borrow::Cow;
use std::io::{self, Write};
use std::path::PathBuf;

use rustyline::completion::Completer;
use rustyline::error::ReadlineError;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::history::DefaultHistory;
use rustyline::validate::Validator;
use rustyline::{CompletionType, Config, Context, Editor, Helper};

use super::client::{Client, Value};

/// The logo: the M of Markdown over one entry, a short key and its value.
const LOGO: [&str; 4] = ["█▄    ▄█", "█ ▀▄▄▀ █", "█      █", "▀▀ ▀▀▀▀▀"];

/// The yellow of the logo, on terminals of 24 bits and of fewer.
#[derive(Clone, Copy)]
struct Paint {
    yellow: &'static str,
    dim: &'static str,
    reset: &'static str,
}

impl Paint {
    fn new() -> Self {
        let set = |name: &str| std::env::var(name).unwrap_or_default();

        if !set("NO_COLOR").is_empty() || set("TERM") == "dumb" {
            return Self {
                yellow: "",
                dim: "",
                reset: "",
            };
        }

        let full = matches!(set("COLORTERM").as_str(), "truecolor" | "24bit");
        Self {
            yellow: if full {
                "\x1b[38;2;248;194;0m"
            } else {
                "\x1b[33m"
            },
            dim: "\x1b[2m",
            reset: "\x1b[0m",
        }
    }

    fn yellow(self, text: &str) -> String {
        format!("{}{text}{}", self.yellow, self.reset)
    }

    fn dim(self, text: &str) -> String {
        format!("{}{text}{}", self.dim, self.reset)
    }
}

struct Prompter {
    paint: Paint,
    /// The server's command names, in capitals.
    names: Vec<String>,
}

impl Completer for Prompter {
    type Candidate = String;

    fn complete(
        &self,
        line: &str,
        at: usize,
        _: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<String>)> {
        Ok((0, completions(&self.names, &line[..at])))
    }
}

impl Highlighter for Prompter {
    fn highlight_prompt<'b, 's: 'b, 'p: 'b>(&'s self, prompt: &'p str, _: bool) -> Cow<'b, str> {
        Cow::Owned(self.paint.yellow(prompt))
    }
}

impl Hinter for Prompter {
    type Hint = String;
}

impl Validator for Prompter {}
impl Helper for Prompter {}

/// Command names for the first word, in the case it was begun in.
fn completions(names: &[String], typed: &str) -> Vec<String> {
    if typed.is_empty() || typed.contains(char::is_whitespace) {
        return Vec::new();
    }

    let lower = typed.chars().all(|c| !c.is_ascii_uppercase());
    let wanted = typed.to_ascii_uppercase();
    names
        .iter()
        .filter(|name| name.starts_with(&wanted))
        .map(|name| {
            if lower {
                name.to_ascii_lowercase()
            } else {
                name.clone()
            }
        })
        .collect()
}

fn command_names(client: &mut Client) -> Vec<String> {
    let Ok(Value::Array(items) | Value::Set(items)) = client.call(&["COMMAND", "LIST"]) else {
        return Vec::new();
    };
    let mut names: Vec<String> = items
        .into_iter()
        .filter_map(|item| match item {
            // Subcommands are told as `name|sub`.
            Value::Bulk(name) if !name.contains(&b'|') => {
                Some(String::from_utf8_lossy(&name).to_ascii_uppercase())
            }
            _ => None,
        })
        .collect();
    names.sort_unstable();
    names
}

/// Whether a line may stay in the history file, which others might read.
fn keeps(line: &str) -> bool {
    let line = line.to_ascii_lowercase();
    let mut words = line.split_whitespace();
    let secret = match words.next() {
        Some("auth" | "hello" | "migrate") => true,
        Some("acl") => words.next() == Some("setuser"),
        Some("config") => line.contains("pass") || line.contains("auth"),
        _ => false,
    };
    !secret
}

fn history_file() -> Option<PathBuf> {
    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".mq-kv_history"))
}

fn welcome(paint: Paint, addr: &str) {
    let lines = [
        format!(
            "{} {}",
            paint.yellow("mq-kv"),
            paint.dim(concat!("v", env!("CARGO_PKG_VERSION")))
        ),
        paint.dim(&format!("connected to {addr}")),
        format!("Type {} to see how to use it.", paint.yellow("help")),
        String::new(),
    ];
    println!();

    for (mark, line) in LOGO.iter().zip(lines) {
        // The bars are one wider than the letter.
        println!("  {}   {line}", paint.yellow(&format!("{mark:<9}")));
    }

    println!();
}

const HELP: &str = "\
Type a command of the server, such as `SET name value`. Quote words with spaces.

  Tab            complete a command name
  ↑ / ↓          earlier lines
  Ctrl+R         search them
  COMMAND DOCS name    what a command takes
  clear          clear the screen
  exit, quit     leave (also Ctrl+D)";

/// Reads and runs lines until told to leave.
pub fn run(client: &mut Client, raw: bool) -> io::Result<()> {
    let paint = Paint::new();
    welcome(paint, client.addr());
    let config = Config::builder()
        .completion_type(CompletionType::List)
        .auto_add_history(false)
        .build();
    let mut editor: Editor<Prompter, DefaultHistory> =
        Editor::with_config(config).map_err(io::Error::other)?;
    editor.set_helper(Some(Prompter {
        paint,
        names: command_names(client),
    }));
    let history = history_file();

    if let Some(path) = &history {
        // There is none the first time.
        let _ = editor.load_history(path);
    }

    let mut queuing = false;

    loop {
        let db = client.db().map(|db| format!("[{db}]")).unwrap_or_default();
        let state = if queuing { "(TX)" } else { "" };
        let prompt = format!("{}{db}{state}> ", client.addr());

        let line = match editor.readline(&prompt) {
            Ok(line) => line,
            // Drops the line, as a shell does.
            Err(ReadlineError::Interrupted) => continue,
            Err(ReadlineError::Eof) => break,
            Err(e) => return Err(io::Error::other(e)),
        };
        let line = line.trim();

        if line.is_empty() {
            continue;
        }

        if keeps(line) {
            editor.add_history_entry(line).map_err(io::Error::other)?;
        }

        match line.to_ascii_lowercase().as_str() {
            "exit" | "quit" => break,
            "clear" => editor.clear_screen().map_err(io::Error::other)?,
            "help" => println!("{HELP}"),
            lower => {
                let ran = super::run_line(client, line, raw, &mut io::stdout().lock());

                match ran {
                    Ok(true) => match lower.split_whitespace().next() {
                        Some("multi") => queuing = true,
                        Some("exec" | "discard" | "reset") => queuing = false,
                        _ => {}
                    },
                    // `EXEC` ends it even so.
                    Ok(false) => queuing &= lower != "exec",
                    // The next line connects again.
                    Err(e) => {
                        queuing = false;
                        eprintln!("mq-kv: {e}");
                    }
                }
            }
        }

        io::stdout().flush()?;
    }

    if let Some(path) = &history
        && let Err(e) = editor.save_history(path)
    {
        eprintln!("mq-kv: history not saved: {e}");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_completed_in_the_case_begun() {
        let names = ["GET".to_string(), "GETDEL".to_string(), "SET".to_string()];
        assert_eq!(completions(&names, "ge"), ["get", "getdel"]);
        assert_eq!(completions(&names, "GETD"), ["GETDEL"]);
        assert!(completions(&names, "get k").is_empty());
    }

    #[test]
    fn secrets_stay_out_of_the_history() {
        assert!(!keeps("AUTH secret"));
        assert!(!keeps("config set requirepass secret"));
        assert!(!keeps("ACL SETUSER a on >secret"));
        assert!(keeps("CONFIG GET maxmemory") && keeps("ACL LIST") && keeps("SET auth 1"));
    }
}
