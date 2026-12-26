//! The mq engine that `MQ.EVAL` and `MD.QUERY` run clients' programs on.
//!
//! mq's own default reads modules from disk and uses the process's standard
//! streams: a client could read `.mq` files with `include`, block the server in
//! `input`, or write to its log with `print`. Here all of that is in memory,
//! where there is nothing, so only mq's bundled modules can be imported.

use mq_lang::{DefaultModuleResolver, Engine, MemIo, Shared};

/// An engine that reaches nothing outside itself.
pub(crate) struct Sandbox {
    pub engine: Engine<DefaultModuleResolver, MemIo>,
    console: Shared<MemIo>,
}

impl Sandbox {
    pub(crate) fn new() -> Self {
        let console = Shared::new(MemIo::default().capture_console());
        let mut engine = Engine::with_default_io(Shared::clone(&console));
        engine.load_builtin_module();
        Self { engine, console }
    }

    /// Whether a program has printed: what it did is kept, so the engine is
    /// then better replaced.
    pub(crate) fn has_printed(&self) -> bool {
        !self.console.stdout_lines().is_empty() || !self.console.stderr_lines().is_empty()
    }
}
