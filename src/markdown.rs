//! A Markdown value: the source, plus where its headings are.

use std::ops::Range;
use std::sync::Arc;

use mq_markdown::{Markdown, Node};

use crate::memory;

/// Parsing runs on the event loop, so documents are kept small.
pub const MAX_DOCUMENT: usize = 4 * 1024 * 1024;
/// Deeper quote or list markers could exhaust the parser's stack.
const MAX_NESTING: usize = 64;

/// A heading of a document.
#[derive(Clone)]
pub struct Heading {
    /// 1 for `#`, 2 for `##`, and so on.
    pub level: u8,
    /// Its text.
    pub title: String,
    start: usize,
}

/// A Markdown document with its headings indexed.
#[derive(Clone)]
pub struct Document {
    /// Shared with the queries that read it.
    source: Arc<String>,
    headings: Vec<Heading>,
}

/// Whether some line opens more nested blocks than the parser should see.
fn too_deep(source: &str) -> bool {
    source.lines().any(|line| {
        let markers = line
            .bytes()
            .take_while(|b| matches!(b, b'>' | b'-' | b'*' | b'+' | b' ' | b'\t'))
            .filter(|b| !matches!(b, b' ' | b'\t'))
            .count();
        let indent = line.len() - line.trim_start().len();
        // A long rule such as `-----` is one block.
        (markers > MAX_NESTING && !line.trim().bytes().all(|b| b == b'-' || b == b'*'))
            || indent > MAX_NESTING * 4
    })
}

impl Document {
    /// Parses `source`.
    pub fn parse(source: String) -> Result<Self, &'static str> {
        if source.len() > MAX_DOCUMENT {
            return Err("ERR Markdown document exceeds 4 MiB");
        }

        if too_deep(&source) {
            return Err("ERR Markdown is nested too deeply");
        }

        let parsed =
            Markdown::from_markdown_str(&source).map_err(|_| "ERR cannot parse Markdown")?;
        let lines: Vec<usize> = std::iter::once(0)
            .chain(source.match_indices('\n').map(|(i, _)| i + 1))
            .collect();
        let headings = parsed
            .nodes
            .iter()
            .filter_map(|node| {
                let Node::Heading(heading) = node else {
                    return None;
                };

                let line = node.position()?.start.line;
                Some(Heading {
                    level: heading.depth.into(),
                    title: heading
                        .values
                        .iter()
                        .map(Node::value)
                        .collect::<String>()
                        .trim()
                        .to_string(),
                    start: *lines.get((line as usize).checked_sub(1)?)?,
                })
            })
            .collect();
        Ok(Self {
            source: Arc::new(source),
            headings,
        })
    }

    /// The text as stored.
    pub fn source(&self) -> &str {
        &self.source
    }

    /// The text, to be read on another thread.
    pub fn share(&self) -> Arc<String> {
        self.source.clone()
    }

    /// Bytes the text takes on the heap, which a copy of this shares.
    pub fn shared_size(&self) -> usize {
        memory::taken(self.source.capacity()) + memory::taken(size_of::<String>() + 16)
    }

    /// Headings in the order they appear.
    pub fn headings(&self) -> &[Heading] {
        &self.headings
    }

    /// The first section called `name`, with its subsections. `## name` also
    /// requires the level.
    fn range(&self, name: &str) -> Option<Range<usize>> {
        let title = name.trim_start_matches('#');
        let level = name.len() - title.len();

        let (title, level) = if level > 0 && title.starts_with(' ') {
            (title.trim(), Some(level))
        } else {
            (name.trim(), None)
        };

        let at = self
            .headings
            .iter()
            .position(|h| h.title == title && level.is_none_or(|l| usize::from(h.level) == l))?;
        let found = &self.headings[at];
        let end = self.headings[at + 1..]
            .iter()
            .find(|h| h.level <= found.level)
            .map_or(self.source.len(), |h| h.start);
        Some(found.start..end)
    }

    /// The text of the section headed `name`.
    pub fn section(&self, name: &str) -> Option<&str> {
        self.range(name).map(|r| self.source[r].trim_end())
    }

    /// The source with `text` added at the end of the section, which is created
    /// at the end of the document if missing.
    pub fn appended(&self, name: &str, text: &str) -> String {
        let mut out = String::with_capacity(self.source.len() + text.len() + name.len() + 8);

        let (head, tail) = match self.range(name) {
            Some(r) => self.source.split_at(r.end),
            None => (self.source.as_str(), ""),
        };

        out.push_str(head.trim_end());

        if self.range(name).is_none() {
            if !out.is_empty() {
                out.push_str("\n\n");
            }

            if !name.starts_with('#') {
                out.push_str("## ");
            }

            out.push_str(name.trim());
            out.push('\n');
        }

        out.push('\n');
        out.push_str(text.trim_end());
        out.push('\n');

        if !tail.is_empty() {
            out.push('\n');
            out.push_str(tail);
        }

        out
    }
}
