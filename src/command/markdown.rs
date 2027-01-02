use std::cell::RefCell;
use std::sync::Arc;
use std::time::Duration;

use mq_lang::{CompiledProgram, parse_markdown_input};

use super::table::MarkdownCmd;
use super::{Context, Error, Result, typed};
use crate::db::{Bytes, Value};
use crate::markdown::{Document, MAX_DOCUMENT};
use crate::resp::Reply;
use crate::sandbox::Sandbox;

/// In a transaction a query holds up every client, so it gets little time.
const QUERY_TIMEOUT: Duration = Duration::from_millis(100);
/// On a thread of its own it only holds up other queries.
const DEFERRED_TIMEOUT: Duration = Duration::from_secs(1);
/// Shorter documents are parsed sooner than a thread takes them up.
const LEAST_DEFERRED: usize = 16 * 1024;
const QUERY_DEPTH: u32 = 128;
const MAX_PROGRAM: usize = 4 * 1024;
const MAX_RESULT: usize = 8 * 1024 * 1024;
/// Compiles before the engine is replaced, as each one grows it.
const COMPILES_PER_ENGINE: usize = 32;

/// A query and the document as it was when it was asked.
#[derive(Debug)]
pub struct Query {
    source: Arc<String>,
    program: String,
}

impl Query {
    /// Runs it on a thread that serves no clients.
    fn run(&self) -> Reply {
        run_query(&self.source, &self.program, DEFERRED_TIMEOUT)
    }
}

/// What takes long of a command, to be done on another thread.
#[derive(Debug)]
pub enum Job {
    /// The command is done but for this.
    Query(Query),
    /// The command has changed nothing yet, and is to run again with what comes
    /// of this.
    Parse(String),
}

/// What came of a job.
pub enum Outcome {
    /// What the command replies.
    Reply(Reply),
    /// `None` if it cannot be parsed, which the command finds out again.
    Parsed(Option<Box<Document>>),
}

impl Job {
    /// Does it on a thread that serves no clients.
    pub fn run(self) -> Outcome {
        match self {
            Self::Query(query) => Outcome::Reply(query.run()),
            Self::Parse(source) => Outcome::Parsed(Document::parse(source).ok().map(Box::new)),
        }
    }

    /// Bytes of the document.
    pub fn size(&self) -> usize {
        match self {
            Self::Query(query) => query.source.len(),
            Self::Parse(source) => source.len(),
        }
    }
}

/// Whether the command that runs now may leave what takes long for later.
#[derive(Default)]
pub enum Deferral {
    /// It is done at once.
    #[default]
    Refused,
    /// It may be left here.
    Offered,
    /// It was left here, and what the command replied means nothing.
    Taken(Job),
    /// It was left before, and this came of it.
    Parsed(Box<Document>),
}

/// Parses what a command is about to store, unless that was done already.
/// `None` if it is left for later, and the command is to change nothing.
fn parse(ctx: &mut Context, source: String) -> std::result::Result<Option<Document>, Error> {
    match std::mem::take(&mut ctx.db.deferral) {
        // It may be for what has changed since.
        Deferral::Parsed(document) if *document.source() == source => {
            return Ok(Some(*document));
        }
        Deferral::Offered if (LEAST_DEFERRED..=MAX_DOCUMENT).contains(&source.len()) => {
            ctx.db.deferral = Deferral::Taken(Job::Parse(source));
            return Ok(None);
        }
        _ => {}
    }

    Document::parse(source).map(Some).map_err(Error::Other)
}

fn text(arg: &[u8]) -> std::result::Result<&str, Error> {
    std::str::from_utf8(arg).map_err(|_| Error::Other("ERR Markdown commands take UTF-8"))
}

fn bulk(s: &str) -> Reply {
    Reply::Bulk(s.as_bytes().to_vec())
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: MarkdownCmd, args: &[Bytes]) -> Result {
    use MarkdownCmd as C;

    match (command, args) {
        (C::Set, [_, key, source]) => {
            let Some(document) = parse(ctx, text(source)?.to_string())? else {
                return Ok(Reply::Null);
            };
            ctx.db
                .set(key, Value::Markdown(Box::new(document)), ctx.now);
            ctx.record(args);
            Ok(Reply::ok())
        }
        (C::Get, [_, key]) => {
            Ok(typed!(ctx, key, Markdown).map_or(Reply::Null, |d| bulk(d.source())))
        }
        (C::Toc, [_, key]) => Ok(Reply::Array(typed!(ctx, key, Markdown).map_or(
            Vec::new(),
            |d| {
                d.headings()
                    .iter()
                    .map(|h| bulk(&format!("{} {}", "#".repeat(h.level.into()), h.title)))
                    .collect()
            },
        ))),
        (C::Section, [_, key, section]) => {
            let section = text(section)?;
            Ok(typed!(ctx, key, Markdown)
                .and_then(|d| d.section(section))
                .map_or(Reply::Null, bulk))
        }
        // Keeps the key's expiry.
        (C::Append, [_, key, section, addition]) => {
            let (section, addition) = (text(section)?, text(addition)?);

            if section.trim().is_empty() || section.contains('\n') {
                return Err(Error::Other("ERR a section name is one non-empty line"));
            }

            if addition.len() > MAX_DOCUMENT {
                return Err(Error::Other("ERR Markdown document exceeds 4 MiB"));
            }

            let source = match typed!(ctx, key, Markdown) {
                Some(d) => d.appended(section, addition),
                None => Document::parse(String::new())
                    .map_err(Error::Other)?
                    .appended(section, addition),
            };

            let Some(document) = parse(ctx, source)? else {
                return Ok(Reply::Null);
            };
            let length = document.source().len();

            match typed!(ctx, key, Markdown) {
                Some(d) => **d = document,
                None => ctx
                    .db
                    .set(key, Value::Markdown(Box::new(document)), ctx.now),
            }

            ctx.record(args);
            Ok(Reply::count(length))
        }
        (C::Query, [_, key, program]) => {
            let program = text(program)?;

            if program.is_empty() || program.len() > MAX_PROGRAM {
                return Err(Error::Other("ERR query must be 1 to 4096 bytes"));
            }

            match typed!(ctx, key, Markdown) {
                Some(d) => {
                    let query = Query {
                        source: d.share(),
                        program: program.to_string(),
                    };

                    if matches!(ctx.db.deferral, Deferral::Offered) {
                        ctx.db.deferral = Deferral::Taken(Job::Query(query));
                        return Ok(Reply::Null);
                    }

                    Ok(run_query(&query.source, program, QUERY_TIMEOUT))
                }
                None => Ok(Reply::Array(Vec::new())),
            }
        }
        _ => Err(Error::Arity),
    }
}

struct Engine {
    mq: Sandbox,
    compiled: Vec<(String, CompiledProgram)>,
    compiles: usize,
}

impl Engine {
    fn new() -> Self {
        let mut mq = Sandbox::new();
        mq.engine.set_max_call_stack_depth(QUERY_DEPTH);
        Self {
            mq,
            compiled: Vec::new(),
            compiles: 0,
        }
    }

    fn run(
        &mut self,
        source: &str,
        program: &str,
        timeout: Duration,
    ) -> std::result::Result<Vec<Reply>, String> {
        let at = match self.compiled.iter().position(|(p, _)| p == program) {
            Some(at) => at,
            None => {
                self.compiles += 1;
                let compiled = self.mq.engine.compile(program).map_err(|e| e.to_string())?;
                self.compiled.push((program.to_string(), compiled));
                self.compiled.len() - 1
            }
        };

        self.mq.engine.set_timeout(timeout);
        let input = parse_markdown_input(source).map_err(|e| e.to_string())?;
        let output = self
            .mq
            .engine
            .eval_compiled(&self.compiled[at].1, input.into_iter())
            .map_err(|e| e.to_string())?;
        let mut size = 0;
        let mut replies = Vec::new();

        for value in output.compact() {
            let value = value.to_string();
            size += value.len();

            if size > MAX_RESULT {
                return Err("result exceeds 8 MiB".into());
            }

            if !value.is_empty() {
                replies.push(Reply::Bulk(value.into_bytes()));
            }
        }

        Ok(replies)
    }
}

thread_local! {
    static ENGINE: RefCell<Option<Engine>> = const { RefCell::new(None) };
}

fn run_query(source: &str, program: &str, timeout: Duration) -> Reply {
    ENGINE.with(|cell| {
        let mut slot = cell.borrow_mut();

        if slot
            .as_ref()
            .is_some_and(|e| e.compiles >= COMPILES_PER_ENGINE || e.mq.has_printed())
        {
            *slot = None;
        }
        let engine = slot.get_or_insert_with(Engine::new);
        // A panic in the query language must not take the server down.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            engine.run(source, program, timeout)
        }));
        match outcome {
            Ok(Ok(replies)) => Reply::Array(replies),
            Ok(Err(message)) => Reply::Error(format!("ERR query: {message}")),
            Err(_) => {
                *slot = None;
                Reply::Error("ERR query failed".into())
            }
        }
    })
}
