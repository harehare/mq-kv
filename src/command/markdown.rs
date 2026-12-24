use std::cell::RefCell;
use std::time::Duration;

use mq_lang::{CompiledProgram, DefaultEngine, parse_markdown_input};

use super::table::MarkdownCmd;
use super::{Context, Error, Result, typed};
use crate::db::{Bytes, Value};
use crate::markdown::{Document, MAX_DOCUMENT};
use crate::resp::Reply;

/// A query holds up every client, so it gets little time.
const QUERY_TIMEOUT: Duration = Duration::from_millis(100);
const QUERY_DEPTH: u32 = 128;
const MAX_PROGRAM: usize = 4 * 1024;
const MAX_RESULT: usize = 8 * 1024 * 1024;
/// Compiles before the engine is replaced, as each one grows it.
const COMPILES_PER_ENGINE: usize = 32;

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
            let document = Document::parse(text(source)?.to_string()).map_err(Error::Other)?;
            ctx.db
                .set(key.clone(), Value::Markdown(Box::new(document)), ctx.now);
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

            let document = Document::parse(source).map_err(Error::Other)?;
            let length = document.source().len();

            match typed!(ctx, key, Markdown) {
                Some(d) => **d = document,
                None => ctx
                    .db
                    .set(key.clone(), Value::Markdown(Box::new(document)), ctx.now),
            }

            ctx.record(args);
            Ok(Reply::Int(length as i64))
        }
        (C::Query, [_, key, program]) => {
            let program = text(program)?;

            if program.is_empty() || program.len() > MAX_PROGRAM {
                return Err(Error::Other("ERR query must be 1 to 4096 bytes"));
            }

            match typed!(ctx, key, Markdown) {
                Some(d) => Ok(query(d.source(), program)),
                None => Ok(Reply::Array(Vec::new())),
            }
        }
        _ => Err(Error::Arity),
    }
}

struct Engine {
    engine: DefaultEngine,
    compiled: Vec<(String, CompiledProgram)>,
    compiles: usize,
}

impl Engine {
    /// Files, environment variables, the network and processes are all denied
    /// by the engine's default.
    fn new() -> Self {
        let mut engine = DefaultEngine::default();
        engine.load_builtin_module();
        engine.set_timeout(QUERY_TIMEOUT);
        engine.set_max_call_stack_depth(QUERY_DEPTH);
        Self {
            engine,
            compiled: Vec::new(),
            compiles: 0,
        }
    }

    fn run(&mut self, source: &str, program: &str) -> std::result::Result<Vec<Reply>, String> {
        let at = match self.compiled.iter().position(|(p, _)| p == program) {
            Some(at) => at,
            None => {
                self.compiles += 1;
                let compiled = self.engine.compile(program).map_err(|e| e.to_string())?;
                self.compiled.push((program.to_string(), compiled));
                self.compiled.len() - 1
            }
        };

        let input = parse_markdown_input(source).map_err(|e| e.to_string())?;
        let output = self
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

fn query(source: &str, program: &str) -> Reply {
    ENGINE.with(|cell| {
        let mut slot = cell.borrow_mut();

        if slot
            .as_ref()
            .is_some_and(|e| e.compiles >= COMPILES_PER_ENGINE)
        {
            *slot = None;
        }
        let engine = slot.get_or_insert_with(Engine::new);
        // A panic in the query language must not take the server down.
        let outcome =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| engine.run(source, program)));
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
