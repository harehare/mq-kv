//! Writing replies: as `redis-cli` does to a terminal, or as they are.

use std::io::{self, Write};

use super::client::Value;

/// Commands whose reply is a text to read, shown line by line.
const TEXTS: [&str; 7] = [
    "MEM.SEARCH",
    "INFO",
    "MD.GET",
    "MD.SECTION",
    "CLIENT",
    "CLUSTER",
    "MEMORY",
];

/// Writes the reply to the command `name`.
pub fn write(value: &Value, name: &[u8], raw: bool, out: &mut impl Write) -> io::Result<()> {
    if raw {
        return plain(value, out);
    }

    match value {
        Value::Verbatim(text) => text_lines(text, out),
        Value::Bulk(text)
            if text.contains(&b'\n')
                && TEXTS
                    .iter()
                    .any(|t| name.eq_ignore_ascii_case(t.as_bytes())) =>
        {
            text_lines(text, out)
        }
        _ => {
            for line in lines(value) {
                writeln!(out, "{line}")?;
            }

            Ok(())
        }
    }
}

/// A text for people, line by line.
fn text_lines(text: &[u8], out: &mut impl Write) -> io::Result<()> {
    for line in String::from_utf8_lossy(text).lines() {
        writeln!(out, "{}", harmless(line))?;
    }

    Ok(())
}

/// The bytes, one item to a line, for a program to read.
fn plain(value: &Value, out: &mut impl Write) -> io::Result<()> {
    let bytes: &[u8] = match value {
        Value::Status(s) | Value::Error(s) => s.as_bytes(),
        Value::Bulk(bytes) => bytes,
        Value::Int(n) => return writeln!(out, "{n}"),
        Value::Null => b"",
        Value::Double(text) | Value::BigNumber(text) => text.as_bytes(),
        Value::Verbatim(bytes) => bytes,
        Value::Bool(yes) => return writeln!(out, "{}", u8::from(*yes)),
        Value::Array(items) | Value::Set(items) | Value::Push(items) => {
            return items.iter().try_for_each(|item| plain(item, out));
        }
        Value::Map(pairs) => {
            return pairs.iter().try_for_each(|(key, value)| {
                plain(key, out)?;
                plain(value, out)
            });
        }
    };
    out.write_all(bytes)?;
    out.write_all(b"\n")
}

/// Text from the server as it may be put on a terminal: what is stored there
/// must not move the cursor or change its colors.
fn harmless(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() && c != '\t' { '·' } else { c })
        .collect()
}

fn escape(c: char, into: &mut String) {
    match c {
        '"' | '\\' => into.extend(['\\', c]),
        '\n' => into.push_str("\\n"),
        '\r' => into.push_str("\\r"),
        '\t' => into.push_str("\\t"),
        c if c.is_control() => into.push_str(&format!("\\u{{{:x}}}", u32::from(c))),
        c => into.push(c),
    }
}

fn quoted(bytes: &[u8]) -> String {
    let mut quoted = String::from("\"");

    // What is not text is shown byte by byte.
    match std::str::from_utf8(bytes) {
        Ok(text) => text.chars().for_each(|c| escape(c, &mut quoted)),
        Err(_) => {
            for &b in bytes {
                if b.is_ascii() {
                    escape(char::from(b), &mut quoted);
                } else {
                    quoted.push_str(&format!("\\x{b:02x}"));
                }
            }
        }
    }

    quoted.push('"');
    quoted
}

/// Items one after another, each behind its number and `mark`.
fn numbered(items: impl ExactSizeIterator<Item = Vec<String>>, mark: char) -> Vec<String> {
    let width = items.len().to_string().len();
    let mut all = Vec::new();

    for (number, item) in (1..).zip(items) {
        for (at, line) in item.into_iter().enumerate() {
            if at == 0 {
                all.push(format!("{number:width$}{mark} {line}"));
            } else {
                all.push(format!("{:width$}  {line}", ""));
            }
        }
    }

    all
}

fn lines(value: &Value) -> Vec<String> {
    match value {
        Value::Status(s) => vec![harmless(s)],
        Value::Error(e) => vec![format!("(error) {}", harmless(e))],
        Value::Int(n) => vec![format!("(integer) {n}")],
        Value::Double(n) => vec![format!("(double) {}", harmless(n))],
        Value::BigNumber(n) => vec![format!("(big number) {}", harmless(n))],
        Value::Bool(yes) => vec![format!("({yes})")],
        Value::Bulk(bytes) | Value::Verbatim(bytes) => vec![quoted(bytes)],
        Value::Null => vec!["(nil)".into()],
        Value::Array(items) | Value::Set(items) | Value::Push(items) if items.is_empty() => {
            vec![match value {
                Value::Set(_) => "(empty set)".into(),
                _ => "(empty array)".into(),
            }]
        }
        Value::Array(items) | Value::Push(items) => numbered(items.iter().map(lines), ')'),
        Value::Set(items) => numbered(items.iter().map(lines), '~'),
        Value::Map(pairs) if pairs.is_empty() => vec!["(empty hash)".into()],
        Value::Map(pairs) => numbered(
            pairs.iter().map(|(key, value)| {
                let mut entry = lines(key);
                let mut value = lines(value).into_iter();
                let last = entry.pop().unwrap_or_default();
                let first = value.next().unwrap_or_default();
                entry.push(format!("{last} => {first}"));
                entry.extend(value.map(|line| format!("   {line}")));
                entry
            }),
            '#',
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(value: &Value, command: &str, raw: bool) -> Vec<u8> {
        let mut out = Vec::new();
        write(value, command.as_bytes(), raw, &mut out).unwrap();
        out
    }

    #[test]
    fn a_terminal_gets_what_is_safe_to_show() {
        let bulk = |s: &[u8]| Value::Bulk(s.to_vec());
        let reply = Value::Array(vec![
            bulk(b"a\n\x1b[2J\"z"),
            Value::Array(vec![Value::Int(1), bulk(b"\xff")]),
            Value::Null,
        ]);
        assert_eq!(
            String::from_utf8(written(&reply, "LRANGE", false)).unwrap(),
            "1) \"a\\n\\u{1b}[2J\\\"z\"\n2) 1) (integer) 1\n   2) \"\\xff\"\n3) (nil)\n"
        );
        let text = bulk("# 見出し\n\x1b[31mred".as_bytes());
        assert_eq!(
            String::from_utf8(written(&text, "md.get", false)).unwrap(),
            "# 見出し\n·[31mred\n"
        );
    }

    #[test]
    fn resp3_tells_maps_and_sets_apart() {
        let bulk = |s: &str| Value::Bulk(s.as_bytes().to_vec());
        let reply = Value::Map(vec![
            (
                bulk("a"),
                Value::Set(vec![Value::Bool(true), Value::Double("1.5".into())]),
            ),
            (bulk("b"), bulk("c")),
        ]);
        assert_eq!(
            String::from_utf8(written(&reply, "HGETALL", false)).unwrap(),
            "1# \"a\" => 1~ (true)\n      2~ (double) 1.5\n2# \"b\" => \"c\"\n"
        );
    }

    #[test]
    fn a_program_gets_the_bytes() {
        let reply = Value::Array(vec![Value::Bulk(b"a\x00\xff".to_vec()), Value::Int(2)]);
        assert_eq!(written(&reply, "GET", true), b"a\x00\xff\n2\n");
    }
}
