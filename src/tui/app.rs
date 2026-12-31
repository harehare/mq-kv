//! What is on the screen, and what keys do to it.

use std::io;

use mq_kv::config_file;
use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use super::client::{Client, Value};

/// Keys read at a time.
const PAGE: usize = 500;
/// Items of a collection that are shown.
const SHOWN: &str = "200";
const LAST_SHOWN: &str = "199";
/// Bytes of a string that are shown.
const LONGEST: &str = "65535";

/// What the keys typed go to.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Mode {
    Browse,
    Filter,
    Command,
}

/// A key in the list.
pub struct Key {
    pub name: String,
    pub kind: String,
}

/// What the right side shows: a key, or what a command replied.
#[derive(Default)]
pub struct Detail {
    pub title: String,
    pub lines: Vec<String>,
}

pub struct App {
    pub client: Client,
    pub mode: Mode,
    pub keys: Vec<Key>,
    /// Where `SCAN` goes on, 0 once all are listed.
    cursor: u64,
    pub selected: usize,
    pub filter: String,
    pub input: String,
    /// Bytes of the input before the cursor.
    pub at: usize,
    /// Whether moving scrolls what is shown, not the list.
    pub reading: bool,
    history: Vec<String>,
    recalled: usize,
    pub detail: Detail,
    /// Lines of the detail above what is seen.
    pub scroll: usize,
    /// Whether the detail is a reply, which a refresh is not to replace.
    replied: bool,
    pub status: String,
    pub done: bool,
}

/// Text from the server as it may be put on a terminal: what is stored there
/// must not move the cursor or change its colors.
pub fn clean(text: &str) -> String {
    text.chars()
        .map(|c| match c {
            '\t' => ' ',
            c if c.is_control() => '·',
            c => c,
        })
        .collect()
}

fn lines_of(text: &str) -> Vec<String> {
    text.split('\n')
        .map(|line| clean(line.strip_suffix('\r').unwrap_or(line)))
        .collect()
}

/// A reply as `valkey-cli` shows one.
pub fn format(value: &Value, indent: usize, into: &mut Vec<String>) {
    let pad = " ".repeat(indent);

    match value {
        Value::Array(items) if items.is_empty() => into.push(format!("{pad}(empty)")),
        Value::Array(items) => {
            for (number, item) in (1..).zip(items) {
                if let Value::Array(_) = item {
                    into.push(format!("{pad}{number})"));
                    format(item, indent + 3, into);
                } else {
                    let mut lines = Vec::new();
                    format(item, 0, &mut lines);
                    let mut lines = lines.into_iter();
                    let first = lines.next().unwrap_or_default();
                    into.push(format!("{pad}{number}) {first}"));
                    into.extend(lines.map(|line| format!("{pad}   {line}")));
                }
            }
        }
        Value::Error(e) => into.push(format!("{pad}(error) {}", clean(e))),
        Value::Int(n) => into.push(format!("{pad}(integer) {n}")),
        other => into.extend(
            lines_of(&other.text())
                .into_iter()
                .map(|l| format!("{pad}{l}")),
        ),
    }
}

/// Items two by two, as `name  value`.
fn pairs(items: Vec<Value>) -> Vec<String> {
    let width = items
        .iter()
        .step_by(2)
        .map(|name| name.text().chars().count())
        .max()
        .unwrap_or(0)
        .min(32);
    items
        .chunks(2)
        .map(|pair| {
            let name = clean(&pair[0].text());
            let value = pair.get(1).map(Value::text).unwrap_or_default();
            format!("{name:width$}  {}", clean(&value))
        })
        .collect()
}

/// Entries of a stream, each as its ID and then its fields.
fn entries(reply: Value) -> Vec<String> {
    let mut lines = Vec::new();

    for entry in reply.into_items() {
        let mut parts = entry.into_items().into_iter();
        let id = parts.next().map(|id| id.text()).unwrap_or_default();
        lines.push(format!("#{}", clean(&id)));
        let fields = parts.next().map(Value::into_items).unwrap_or_default();
        lines.extend(pairs(fields).into_iter().map(|line| format!("   {line}")));
    }

    lines
}

/// Whether a command would leave the connection unfit for the screen, which
/// reads over it too.
fn unfit(name: &str) -> bool {
    [
        // They reply again and again.
        "SUBSCRIBE",
        "PSUBSCRIBE",
        "SSUBSCRIBE",
        "MONITOR",
        "SYNC",
        "PSYNC",
        // What the screen reads would be queued with the rest.
        "MULTI",
        // It may change how replies are written.
        "HELLO",
    ]
    .iter()
    .any(|other| name.eq_ignore_ascii_case(other))
}

/// Changes the line being typed, or where in it the cursor is.
fn edit(line: &mut String, at: &mut usize, key: KeyCode) {
    let before = line[..*at].chars().next_back().map_or(0, char::len_utf8);
    let after = line[*at..].chars().next().map_or(0, char::len_utf8);

    match key {
        KeyCode::Char(c) => {
            line.insert(*at, c);
            *at += c.len_utf8();
        }
        KeyCode::Backspace if before > 0 => {
            *at -= before;
            line.remove(*at);
        }
        KeyCode::Delete if after > 0 => {
            line.remove(*at);
        }
        KeyCode::Left => *at -= before,
        KeyCode::Right => *at += after,
        KeyCode::Home => *at = 0,
        KeyCode::End => *at = line.len(),
        _ => {}
    }
}

/// The pattern for what was typed: a word is looked for anywhere in a name.
pub fn pattern(filter: &str) -> String {
    match filter {
        "" => "*".into(),
        glob if glob.contains(['*', '?', '[']) => glob.into(),
        word => format!("*{word}*"),
    }
}

impl App {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            mode: Mode::Browse,
            keys: Vec::new(),
            cursor: 0,
            selected: 0,
            filter: String::new(),
            input: String::new(),
            at: 0,
            reading: false,
            history: Vec::new(),
            recalled: 0,
            detail: Detail::default(),
            scroll: 0,
            replied: false,
            status: String::new(),
            done: false,
        }
    }

    /// Whether there are keys that are not listed yet.
    pub fn more(&self) -> bool {
        self.cursor != 0
    }

    /// Lists the keys from the start, staying on the one selected if it is
    /// still there.
    pub fn reload(&mut self) -> io::Result<()> {
        let before = self.keys.get(self.selected).map(|k| k.name.clone());
        self.keys.clear();
        self.cursor = 0;
        self.load()?;
        let found = before.and_then(|name| self.keys.iter().position(|k| k.name == name));
        self.selected = found.unwrap_or(self.selected.min(self.keys.len().saturating_sub(1)));
        self.read_status()?;
        self.show()
    }

    /// Adds another page of keys.
    fn load(&mut self) -> io::Result<()> {
        let pattern = pattern(&self.filter);
        let mut names = Vec::new();

        loop {
            let cursor = self.cursor.to_string();
            let reply = self
                .client
                .call(&["SCAN", &cursor, "MATCH", &pattern, "COUNT", "500"])?;

            if let Value::Error(e) = &reply {
                return Err(io::Error::other(e.clone()));
            }

            let mut parts = reply.into_items().into_iter();
            self.cursor = parts.next().map_or(0, |c| c.text().parse().unwrap_or(0));
            let found = parts.next().map(Value::into_items).unwrap_or_default();
            names.extend(found.iter().map(Value::text));

            if self.cursor == 0 || names.len() >= PAGE {
                break;
            }
        }

        let asked: Vec<[&str; 2]> = names.iter().map(|n| ["TYPE", n.as_str()]).collect();
        let asked: Vec<&[&str]> = asked.iter().map(|a| a.as_slice()).collect();
        let kinds = self.client.pipeline(&asked)?;
        self.keys
            .extend(names.into_iter().zip(kinds).map(|(name, kind)| Key {
                name,
                kind: kind.text(),
            }));
        self.keys.sort_by(|a, b| a.name.cmp(&b.name));
        self.keys.dedup_by(|a, b| a.name == b.name);
        Ok(())
    }

    fn read_status(&mut self) -> io::Result<()> {
        let size = self.client.call(&["DBSIZE"])?.text();
        let info = self.client.call(&["INFO"])?.text();
        let told = |name: &str| {
            let line = info
                .lines()
                .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'));
            clean(line.unwrap_or("?").trim())
        };
        self.status = format!(
            "{}  keys {size}  memory {}  clients {}  {} ops/s",
            self.client.addr,
            told("used_memory_human"),
            told("connected_clients"),
            told("instantaneous_ops_per_sec"),
        );
        Ok(())
    }

    /// Reads the selected key into the detail.
    fn show(&mut self) -> io::Result<()> {
        self.replied = false;

        let Some(key) = self.keys.get(self.selected) else {
            self.detail = Detail {
                title: "no keys".into(),
                lines: vec!["Add one with `:SET name value`".into()],
            };
            return Ok(());
        };
        let (name, kind) = (key.name.clone(), key.kind.clone());
        let name = name.as_str();
        let ttl = self.client.call(&["PTTL", name])?;
        let size = self.client.call(&["MEMORY", "USAGE", name])?;
        let left = match ttl {
            Value::Int(-2) => "gone".into(),
            Value::Int(n) if n >= 0 => format!("expires in {:.1}s", n as f64 / 1000.0),
            _ => "no expiry".into(),
        };
        let mut lines = vec![
            format!("{kind} · {left} · {} bytes", size.text()),
            String::new(),
        ];
        lines.extend(self.contents(name, &kind)?);
        self.detail = Detail {
            title: clean(name),
            lines,
        };
        Ok(())
    }

    /// What a key holds, read without changing anything.
    fn contents(&mut self, key: &str, kind: &str) -> io::Result<Vec<String>> {
        let client = &mut self.client;
        let mut ask = |args: &[&str]| client.call(args);
        let scanned = |reply: Value| reply.into_items().pop().map(Value::into_items);
        let listed = |reply: Value| {
            let mut lines = Vec::new();
            format(&reply, 0, &mut lines);
            lines
        };

        Ok(match kind {
            "string" => lines_of(&ask(&["GETRANGE", key, "0", LONGEST])?.text()),
            "markdown" => lines_of(&ask(&["MD.GET", key])?.text()),
            "hash" => {
                pairs(scanned(ask(&["HSCAN", key, "0", "COUNT", SHOWN])?).unwrap_or_default())
            }
            "list" => listed(ask(&["LRANGE", key, "0", LAST_SHOWN])?),
            "set" => listed(Value::Array(
                scanned(ask(&["SSCAN", key, "0", "COUNT", SHOWN])?).unwrap_or_default(),
            )),
            "zset" => pairs(ask(&["ZRANGE", key, "0", LAST_SHOWN, "WITHSCORES"])?.into_items()),
            "stream" => entries(ask(&["XREVRANGE", key, "+", "-", "COUNT", SHOWN])?),
            "pathhash" => listed(ask(&["PHPATHSCAN", key, "0", "COUNT", SHOWN])?),
            "memory" => {
                let count = ask(&["MEM.LEN", key])?.text();
                let mut lines = vec![format!("{count} notes"), String::new()];

                // Searching would count as using them, so they are asked for
                // by number.
                let ids: Vec<String> = (1..=200).map(|id| id.to_string()).collect();
                let asked: Vec<[&str; 3]> =
                    ids.iter().map(|id| ["MEM.GET", key, id.as_str()]).collect();
                let asked: Vec<&[&str]> = asked.iter().map(|a| a.as_slice()).collect();

                for (id, note) in ids.iter().zip(client.pipeline(&asked)?) {
                    if note != Value::Null {
                        lines.push(format!("#{id}"));
                        format(&note, 3, &mut lines);
                    }
                }

                lines
            }
            _ => Vec::new(),
        })
    }

    /// Runs the line typed as a command.
    fn run(&mut self, line: &str) -> io::Result<()> {
        let words =
            config_file::words(line).ok_or_else(|| io::Error::other("unbalanced quotes"))?;
        let args: Vec<&str> = words.iter().map(String::as_str).collect();
        let Some(name) = args.first() else {
            return Ok(());
        };

        if unfit(name) {
            return Err(io::Error::other(format!("{name} is not for this screen")));
        }

        let reply = self.client.call(&args)?;
        let mut lines = Vec::new();
        format(&reply, 0, &mut lines);
        self.reload()?;
        self.detail = Detail {
            title: format!("> {}", clean(line)),
            lines,
        };
        self.replied = true;
        self.scroll = 0;
        Ok(())
    }

    /// Reads again what changes by itself.
    pub fn tick(&mut self) {
        let read = self
            .read_status()
            .and_then(|()| if self.replied { Ok(()) } else { self.show() });
        self.report(read);
    }

    /// Puts an error where it is seen.
    fn report(&mut self, result: io::Result<()>) {
        if let Err(e) = result {
            self.detail = Detail {
                title: "error".into(),
                lines: lines_of(&e.to_string()),
            };
            self.replied = true;
        }
    }

    fn select(&mut self, to: usize) -> io::Result<()> {
        let last = self.keys.len().saturating_sub(1);

        if to > last && self.more() {
            self.load()?;
        }

        self.selected = to.min(self.keys.len().saturating_sub(1));
        self.scroll = 0;
        self.show()
    }

    pub fn key(&mut self, key: KeyEvent) {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            self.done = true;
            return;
        }

        let result = match self.mode {
            Mode::Browse => self.browse(key.code),
            Mode::Filter | Mode::Command => self.typing(key.code),
        };
        self.report(result);
    }

    fn scroll_by(&mut self, lines: isize) {
        let last = self.detail.lines.len().saturating_sub(1);
        self.scroll = self.scroll.saturating_add_signed(lines).min(last);
    }

    fn browse(&mut self, key: KeyCode) -> io::Result<()> {
        match key {
            KeyCode::Right | KeyCode::Char('l') => self.reading = true,
            KeyCode::Left | KeyCode::Char('h') => self.reading = false,
            KeyCode::Tab => self.reading = !self.reading,
            KeyCode::Esc if self.reading => self.reading = false,
            KeyCode::Char('j') | KeyCode::Down if self.reading => self.scroll_by(1),
            KeyCode::Char('k') | KeyCode::Up if self.reading => self.scroll_by(-1),
            KeyCode::Char('g') | KeyCode::Home if self.reading => self.scroll = 0,
            KeyCode::Char('G') | KeyCode::End if self.reading => self.scroll_by(isize::MAX),
            KeyCode::Char('q') => self.done = true,
            KeyCode::Char('j') | KeyCode::Down => self.select(self.selected + 1)?,
            KeyCode::Char('k') | KeyCode::Up => self.select(self.selected.saturating_sub(1))?,
            KeyCode::Char('g') | KeyCode::Home => self.select(0)?,
            KeyCode::Char('G') | KeyCode::End => self.select(self.keys.len().saturating_sub(1))?,
            KeyCode::Char('d') | KeyCode::PageDown => self.scroll_by(10),
            KeyCode::Char('u') | KeyCode::PageUp => self.scroll_by(-10),
            KeyCode::Char('r') => self.reload()?,
            KeyCode::Char('/') => {
                self.mode = Mode::Filter;
                self.input = self.filter.clone();
                self.at = self.input.len();
            }
            KeyCode::Char(':') => {
                self.mode = Mode::Command;
                self.input.clear();
                self.at = 0;
                self.recalled = self.history.len();
            }
            KeyCode::Esc if !self.filter.is_empty() => {
                self.filter.clear();
                self.reload()?;
            }
            KeyCode::Esc => self.show()?,
            _ => {}
        }

        Ok(())
    }

    fn typing(&mut self, key: KeyCode) -> io::Result<()> {
        match key {
            KeyCode::Esc => self.mode = Mode::Browse,
            KeyCode::Up | KeyCode::Down if self.mode == Mode::Command => {
                self.recalled = if key == KeyCode::Up {
                    self.recalled.saturating_sub(1)
                } else {
                    (self.recalled + 1).min(self.history.len())
                };
                self.input = self.history.get(self.recalled).cloned().unwrap_or_default();
                self.at = self.input.len();
            }
            KeyCode::Enter => {
                let line = std::mem::take(&mut self.input);
                let was = self.mode;
                self.mode = Mode::Browse;

                if was == Mode::Filter {
                    self.filter = line;
                    self.selected = 0;
                    self.reload()?;
                } else {
                    self.history.push(line.clone());
                    self.run(&line)?;
                }
            }
            key => edit(&mut self.input, &mut self.at, key),
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_text_cannot_drive_the_terminal() {
        assert_eq!(clean("a\x1b[2Jb\tc\u{9b}"), "a·[2Jb c·");
        assert_eq!(lines_of("a\r\nb\rc"), ["a", "b·c"]);
    }

    #[test]
    fn commands_that_would_upset_the_screen_are_refused() {
        assert!(unfit("multi") && unfit("Hello") && unfit("MONITOR"));
        assert!(!unfit("GET") && !unfit("SELECT"));
    }

    #[test]
    fn the_line_is_edited_at_the_cursor() {
        let (mut line, mut at) = (String::new(), 0);
        let keys = [
            KeyCode::Char('あ'),
            KeyCode::Char('c'),
            KeyCode::Left,
            KeyCode::Char('b'),
            KeyCode::Home,
            KeyCode::Backspace,
            KeyCode::Delete,
            KeyCode::Right,
            KeyCode::Right,
            KeyCode::Right,
            KeyCode::Char('d'),
        ];

        for key in keys {
            edit(&mut line, &mut at, key);
        }

        assert_eq!((line.as_str(), at), ("bcd", 3));
    }

    #[test]
    fn a_word_is_looked_for_anywhere() {
        assert_eq!(pattern(""), "*");
        assert_eq!(pattern("user"), "*user*");
        assert_eq!(pattern("user:?"), "user:?");
    }

    #[test]
    fn replies_are_shown_numbered() {
        let bulk = |s: &str| Value::Bulk(s.as_bytes().to_vec());
        let reply = Value::Array(vec![
            bulk("a\nb"),
            Value::Array(vec![Value::Int(1)]),
            Value::Null,
        ]);
        let mut lines = Vec::new();
        format(&reply, 0, &mut lines);
        assert_eq!(
            lines,
            ["1) a", "   b", "2)", "   1) (integer) 1", "3) (nil)"]
        );
    }
}
