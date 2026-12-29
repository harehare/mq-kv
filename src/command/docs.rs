//! `COMMAND DOCS`: what commands do and what they take, read from `docs.txt`.

use std::collections::HashMap;
use std::iter::Peekable;
use std::sync::LazyLock;

use super::table::{
    self, BitCmd, Command, ConnectionCmd, GeoCmd, InspectCmd, KeyCmd, ServerCmd, Spec, StringCmd,
};
use crate::db::Bytes;
use crate::resp::Reply;

/// One line of `docs.txt`.
struct Entry {
    /// In upper case, as it is sent: the subcommand after a space.
    name: &'static str,
    syntax: &'static str,
    summary: &'static str,
    /// How it uses its keys.
    uses: &'static str,
}

static ENTRIES: LazyLock<Vec<Entry>> = LazyLock::new(|| {
    let lines = include_str!("docs.txt").lines();
    lines.filter_map(Entry::parse).collect()
});

impl Entry {
    /// `None` for an empty line or a comment.
    fn parse(line: &'static str) -> Option<Self> {
        let mut parts = line.split(" # ");
        let usage = parts
            .next()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))?;
        let command = usage.split(' ').next()?;
        let after = usage[command.len()..].trim_start();
        let sub = after.split(' ').next().unwrap_or_default();
        let known = table::lookup(command.as_bytes())?.command.subcommands();
        let (name, syntax) = if known.contains(&sub) {
            usage.split_at(command.len() + 1 + sub.len())
        } else {
            usage.split_at(command.len())
        };
        Some(Self {
            name,
            syntax: syntax.trim_start(),
            summary: parts.next()?,
            uses: parts.next().unwrap_or_default(),
        })
    }

    fn of(command: &str, sub: Option<&str>) -> Option<&'static Self> {
        static BY_NAME: LazyLock<HashMap<(&str, Option<&str>), &Entry>> =
            LazyLock::new(|| ENTRIES.iter().map(|e| (e.words(), e)).collect());
        BY_NAME.get(&(command, sub)).copied()
    }

    /// The command and the subcommand.
    fn words(&self) -> (&'static str, Option<&'static str>) {
        match self.name.split_once(' ') {
            Some((command, sub)) => (command, Some(sub)),
            None => (self.name, None),
        }
    }

    fn reply(&self, group: &str) -> Vec<Reply> {
        let mut out = vec![
            text("summary"),
            text(self.summary),
            text("group"),
            text(group),
        ];
        let arguments = arguments(self.syntax);

        if !arguments.is_empty() {
            out.push(text("arguments"));
            out.push(Reply::Array(
                arguments.iter().map(Argument::reply).collect(),
            ));
        }

        out
    }
}

fn text(s: &str) -> Reply {
    Reply::Bulk(s.as_bytes().to_vec())
}

/// What a command takes in one place.
#[derive(Debug, Clone, PartialEq)]
struct Argument {
    name: &'static str,
    /// The word sent before it, or for it.
    token: Option<&'static str>,
    kind: Kind,
    optional: bool,
    multiple: bool,
    /// Whether its token is sent again each time.
    token_again: bool,
}

#[derive(Debug, Clone, PartialEq)]
enum Kind {
    /// Only its token.
    Token,
    /// A value of this type.
    Value(&'static str),
    /// One of these.
    Choice(Vec<Argument>),
    /// All of these, in order.
    Block(Vec<Argument>),
}

impl Argument {
    fn new(name: &'static str, token: Option<&'static str>, kind: Kind) -> Self {
        Self {
            name,
            token,
            kind,
            optional: false,
            multiple: false,
            token_again: false,
        }
    }

    /// `name`, `name:type` or `TOKEN`.
    fn word(word: &'static str) -> Self {
        if !word.contains(|c: char| c.is_ascii_lowercase()) {
            return Self::new(word, Some(word), Kind::Token);
        }

        // The last, as `ip:port` is a name.
        let typed = word
            .rsplit_once(':')
            .filter(|(_, kind)| ["integer", "double", "string"].contains(kind));
        let (name, kind) = typed.unwrap_or_else(|| {
            let kind = match word {
                "key" | "key1" | "key2" | "newkey" | "destkey" | "sourcekey" | "source"
                | "destination" | "src" | "dst" | "existing-key" | "nonexisting-key" => "key",
                "pattern" => "pattern",
                _ if word.starts_with("unix-time") => "unix-time",
                _ => "string",
            };
            (word, kind)
        });
        Self::new(name, None, Kind::Value(kind))
    }

    /// What belongs together, as one.
    fn group(mut items: Vec<Self>) -> Option<Self> {
        if items.len() < 2 {
            return items.pop();
        }

        let leads = |a: &Self| a.kind == Kind::Token && !a.optional;

        if !leads(&items[0]) || leads(&items[1]) {
            return Some(Self::new(items[0].name, None, Kind::Block(items)));
        }

        // A word before one value belongs to it.
        let token = items.remove(0).token;

        if items.len() == 1 && items[0].token.is_none() && !items[0].optional {
            let mut only = items.remove(0);
            only.token = token;
            return Some(only);
        }

        Some(Self::new(
            token.unwrap_or_default(),
            token,
            Kind::Block(items),
        ))
    }

    fn reply(&self) -> Reply {
        let (kind, parts) = match &self.kind {
            Kind::Token => ("pure-token", None),
            Kind::Value(kind) => (*kind, None),
            Kind::Choice(parts) => ("oneof", Some(parts)),
            Kind::Block(parts) => ("block", Some(parts)),
        };
        let mut out = vec![
            text("name"),
            text(&self.name.to_lowercase()),
            text("type"),
            text(kind),
        ];

        if parts.is_none() {
            out.push(text("display_text"));
            out.push(text(&self.name.to_lowercase()));
        }

        if let Some(token) = self.token {
            out.push(text("token"));
            out.push(text(token));
        }

        let flags = [
            self.optional.then_some("optional"),
            self.multiple.then_some("multiple"),
            self.token_again.then_some("multiple_token"),
        ];
        let flags: Vec<Reply> = flags.into_iter().flatten().map(Reply::Simple).collect();

        if !flags.is_empty() {
            out.push(text("flags"));
            out.push(Reply::Set(flags));
        }

        if let Some(parts) = parts {
            out.push(text("arguments"));
            out.push(Reply::Array(parts.iter().map(Self::reply).collect()));
        }

        Reply::Map(out)
    }
}

/// Reads the syntax of a command.
fn arguments(syntax: &'static str) -> Vec<Argument> {
    let mut parts = split(syntax).into_iter().peekable();
    let read = sequence(&mut parts);
    debug_assert!(parts.next().is_none(), "{syntax}");
    read
}

/// Words, brackets and `...`, each on its own.
fn split(syntax: &'static str) -> Vec<&'static str> {
    let mut out = Vec::new();

    for mut word in syntax.split_whitespace() {
        while word.len() > 1 && word.starts_with(['[', '<', '{']) {
            let (bracket, rest) = word.split_at(1);
            out.push(bracket);
            word = rest;
        }

        let end = word.find([']', '>', '}']).unwrap_or(word.len());
        let (name, mut rest) = word.split_at(end);
        let plain = name.strip_suffix("...");
        out.extend(
            [plain.unwrap_or(name)]
                .into_iter()
                .filter(|n| !n.is_empty()),
        );
        out.extend(plain.map(|_| "..."));

        while !rest.is_empty() {
            let size = if rest.starts_with("...") { 3 } else { 1 };
            let (part, after) = rest.split_at(size);
            out.push(part);
            rest = after;
        }
    }

    out
}

type Parts = Peekable<std::vec::IntoIter<&'static str>>;

/// What follows, up to the end, a closing bracket or `|`.
fn sequence(parts: &mut Parts) -> Vec<Argument> {
    let mut out = Vec::new();

    while let Some(part) = parts.next_if(|p| !["]", ">", "}", "|"].contains(p)) {
        let read = match part {
            "[" => choice(parts).map(|a| Argument {
                optional: true,
                ..a
            }),
            "<" => choice(parts),
            "{" => {
                let items = sequence(parts);
                parts.next();
                Argument::group(items)
            }
            word => Some(Argument::word(word)),
        };
        let Some(mut argument) = read else {
            continue;
        };

        if parts.next_if_eq(&"...").is_some() {
            argument.multiple = true;
            argument.token_again = argument.token.is_some();
        }

        out.push(argument);
    }

    out
}

/// One of several, up to and with the closing bracket.
fn choice(parts: &mut Parts) -> Option<Argument> {
    let mut among = Vec::new();

    loop {
        among.extend(Argument::group(sequence(parts)));

        if parts.next() != Some("|") {
            break;
        }
    }

    if among.len() < 2 {
        return among.pop();
    }

    Some(Argument::new(among[0].name, None, Kind::Choice(among)))
}

/// The group that Valkey lists a command in.
fn group(command: Command) -> &'static str {
    match command {
        Command::Connection(
            ConnectionCmd::Cluster
            | ConnectionCmd::Asking
            | ConnectionCmd::Readonly
            | ConnectionCmd::Readwrite,
        ) => "cluster",
        Command::Connection(ConnectionCmd::Command)
        | Command::Keys(KeyCmd::Dbsize | KeyCmd::Flushdb | KeyCmd::Flushall | KeyCmd::Swapdb) => {
            "server"
        }
        Command::Server(ServerCmd::Client) | Command::Connection(_) => "connection",
        Command::Server(ServerCmd::Wait | ServerCmd::Waitaof)
        | Command::Keys(_)
        | Command::Inspect(InspectCmd::Object)
        | Command::Sort(_) => "generic",
        Command::Server(_) | Command::Inspect(InspectCmd::MemoryOf) => "server",
        Command::PubSub(_) => "pubsub",
        Command::Transaction(_) => "transactions",
        Command::String(_) => "string",
        Command::Hash(_) => "hash",
        Command::PathHash(_) => "pathhash",
        Command::List(_) => "list",
        Command::Geo(_) => "geo",
        Command::Hll(_) => "hyperloglog",
        Command::Set(_) => "set",
        Command::ZSet(_) => "sorted-set",
        Command::Stream(_) => "stream",
        Command::Bitmap(_) => "bitmap",
        Command::Markdown(_) => "markdown",
        Command::Memory(_) => "memory",
        Command::Script(_) => "scripting",
    }
}

/// `COMMAND DOCS [name...]`: those that exist, or all.
pub(super) fn reply(names: &[Bytes]) -> Reply {
    if names.is_empty() {
        return Reply::Map(table::COMMANDS.iter().flat_map(whole).collect());
    }

    let found = names.iter().flat_map(|name| {
        let mut parts = name.splitn(2, |&b| b == b'|');
        let spec = table::lookup(parts.next().unwrap_or_default());

        match (spec, parts.next()) {
            (Some(spec), None) => whole(spec),
            (Some(spec), Some(sub)) => {
                let mut known = spec.command.subcommands().iter();
                known
                    .find(|k| sub.eq_ignore_ascii_case(k.as_bytes()))
                    .map_or_else(Vec::new, |sub| of_subcommand(spec, sub))
            }
            (None, _) => Vec::new(),
        }
    });
    Reply::Map(found.collect())
}

/// The name of a command and what is known of it, with its subcommands.
fn whole(spec: &Spec) -> Vec<Reply> {
    let Some(entry) = Entry::of(spec.name, None) else {
        return Vec::new();
    };
    let mut out = entry.reply(group(spec.command));
    let subcommands = spec.command.subcommands();

    if !subcommands.is_empty() {
        out.push(text("subcommands"));
        out.push(Reply::Map(
            subcommands
                .iter()
                .flat_map(|sub| of_subcommand(spec, sub))
                .collect(),
        ));
    }

    vec![text(&spec.name.to_lowercase()), Reply::Map(out)]
}

/// The name, arguments and summary of every command and subcommand, without the
/// types of the arguments, which are for programs.
pub fn catalog() -> impl Iterator<Item = (&'static str, String, &'static str)> {
    ENTRIES.iter().map(|entry| {
        let syntax = entry.syntax.replace(":integer", "").replace(":string", "");
        (entry.name, syntax, entry.summary)
    })
}

/// What `HELP` of a command with subcommands tells.
pub(crate) fn help(spec: &Spec) -> Reply {
    let title = format!(
        "{} <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        spec.name
    );
    let mut lines = vec![title];

    for entry in ENTRIES.iter() {
        let (command, Some(sub)) = entry.words() else {
            continue;
        };

        if command == spec.name {
            // What type an argument has is for programs.
            let syntax = entry.syntax.replace(":integer", "").replace(":string", "");
            lines.push(format!("{sub} {syntax}").trim_end().to_string());
            lines.push(format!("    {}", entry.summary));
        }
    }

    Reply::Array(lines.iter().map(|line| text(line)).collect())
}

fn of_subcommand(spec: &Spec, sub: &str) -> Vec<Reply> {
    let Some(entry) = Entry::of(spec.name, Some(sub)) else {
        return Vec::new();
    };
    let about = entry.reply(group(spec.command));
    vec![text(&spec.full_name(sub)), Reply::Map(about)]
}

/// The keys in `args` and how each is used, as in `RW access update`.
pub(crate) fn keys_used<'a>(spec: &Spec, args: &'a [Bytes]) -> Vec<(&'a [u8], &'static str)> {
    let mut keys: Vec<_> = spec.keys(args).collect();

    // Where it stores comes first there, but last among the arguments.
    if matches!(
        spec.command,
        Command::Sort(_) | Command::Geo(GeoCmd::Georadius | GeoCmd::Georadiusbymember)
    ) {
        keys.reverse();
    }

    let uses = match spec.command {
        Command::String(StringCmd::Set) if spec.counts_lookups(args) => "RW access update",
        Command::Bitmap(BitCmd::Bitfield) if spec.counts_lookups(args) => "RO access",
        _ => Entry::of(spec.name, spec.subcommand(args)).map_or("", |e| e.uses),
    };
    let mut uses = uses.split("; ");
    let mut last = uses.next().unwrap_or_default();
    let mut keys = keys.into_iter();
    let mut out: Vec<_> = keys.next().map(|key| (key, last)).into_iter().collect();

    for key in keys {
        last = uses.next().unwrap_or(last);
        out.push((key, last));
    }

    out
}

/// The fewest arguments, and whether there may be more.
fn size(arguments: &[Argument]) -> (usize, bool) {
    let mut all = (0, false);

    for argument in arguments {
        let (least, more) = match &argument.kind {
            Kind::Token => (0, false),
            Kind::Value(_) => (1, false),
            Kind::Block(parts) => size(parts),
            Kind::Choice(parts) => {
                let sizes = parts.iter().map(|p| size(std::slice::from_ref(p)));
                let least = sizes.clone().map(|s| s.0).min().unwrap_or(0);
                (least, sizes.clone().any(|s| s.1 || s.0 != least))
            }
        };

        all.1 |= more || argument.optional || argument.multiple;

        if !argument.optional {
            all.0 += least + usize::from(argument.token.is_some());
        }
    }

    all
}

/// The arity of a subcommand, as `COMMAND` gives it: negative for at least.
pub(super) fn subcommand_arity(spec: &Spec, sub: &str) -> i64 {
    let syntax = Entry::of(spec.name, Some(sub)).map_or("", |e| e.syntax);
    let (least, more) = size(&arguments(syntax));
    let count = i64::try_from(least + 2).unwrap_or(i64::MAX);
    if more { -count } else { count }
}

/// How the keys of a command are used, one after the other; the last goes for
/// those that follow, too. Empty if it takes none.
pub(crate) fn uses(spec: &Spec, sub: Option<&str>) -> Vec<&'static str> {
    let uses = Entry::of(spec.name, sub).map_or("", |e| e.uses);
    uses.split("; ").filter(|u| !u.is_empty()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_command_is_described_as_it_is() {
        const USES: [&str; 8] = [
            "RO", "RW", "OW", "RM", "access", "update", "insert", "delete",
        ];

        let mut described = 0;

        for spec in table::COMMANDS {
            let subcommands = spec.command.subcommands();
            let subs = subcommands.iter().map(|sub| Some(*sub));

            for sub in std::iter::once(None).chain(subs) {
                let name = format!("{} {sub:?}", spec.name);
                let entry = Entry::of(spec.name, sub).expect(&name);
                described += 1;
                assert!(entry.summary.ends_with('.'), "{name}");
                assert!(
                    entry
                        .uses
                        .split([' ', ';'])
                        .all(|u| u.is_empty() || USES.contains(&u))
                );

                let (least, more) = size(&arguments(entry.syntax));
                let least = least + 1 + usize::from(sub.is_some());

                if sub.is_some() {
                    assert!(spec.accepts(least), "{name}: {least}");
                } else if subcommands.is_empty() {
                    // Some take less strictly what they then refuse.
                    // A polygon needs no centre, a circle does.
                    let either = spec.name.starts_with("GEOSEARCH");
                    assert!(either || spec.accepts(least), "{name}: {least}");
                    assert!(spec.arity() < 0 || !more, "{name}");
                    assert_eq!(
                        entry.uses.is_empty(),
                        !spec.takes_keys() && !matches!(spec.name, "EXEC"),
                        "{name}"
                    );
                }
            }
        }

        // None twice, nor for a command that is not there.
        assert_eq!(described, ENTRIES.len());
    }

    #[test]
    fn a_syntax_is_read() {
        let read = arguments(
            "key [ID id...] [GET pattern]... {FIELDS n:integer {field value}...} <A | b>",
        );
        let flags = |a: &Argument| (a.token, a.optional, a.multiple, a.token_again);
        assert_eq!(flags(&read[0]), (None, false, false, false));
        assert_eq!(read[0].kind, Kind::Value("key"));
        assert_eq!(flags(&read[1]), (Some("ID"), true, true, false));
        assert_eq!(flags(&read[2]), (Some("GET"), true, true, true));
        let Kind::Block(fields) = &read[3].kind else {
            panic!("{:?}", read[3]);
        };
        assert_eq!(fields[0].kind, Kind::Value("integer"));
        assert!(fields[1].multiple && matches!(fields[1].kind, Kind::Block(_)));
        assert!(matches!(&read[4].kind, Kind::Choice(among) if among.len() == 2));
    }
}
