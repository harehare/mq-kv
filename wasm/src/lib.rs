//! mq-kv's data commands for a browser. There is no server: one shell holds the
//! databases, and each line typed is run on them.

#![warn(missing_docs)]

mod shell;

pub use shell::{Outcome, Shell, commands, split_commands};

#[cfg(target_arch = "wasm32")]
mod bindings {
    use wasm_bindgen::prelude::*;

    /// The databases of one page.
    #[wasm_bindgen]
    #[derive(Default)]
    pub struct Playground(super::Shell);

    #[wasm_bindgen]
    impl Playground {
        /// Empty databases.
        #[wasm_bindgen(constructor)]
        pub fn new() -> Self {
            Self::default()
        }

        /// Runs one command and returns what it replied, as `redis-cli` shows it.
        /// An error begins with `(error)`.
        pub fn run(&mut self, command: &str) -> String {
            self.0.run(command).text
        }

        /// The keys in use, as type and name in turn, `limit` keys at most.
        pub fn keys(&mut self, limit: usize) -> Vec<String> {
            let keys = self.0.keys(limit).into_iter();
            keys.flat_map(|(kind, name)| [kind.to_string(), name])
                .collect()
        }

        /// The number of the database that commands run in.
        pub fn database(&self) -> u8 {
            self.0.database()
        }
    }

    /// Each command that works here as name, arguments and summary in turn.
    #[wasm_bindgen]
    pub fn catalog() -> Vec<String> {
        let commands = super::commands();
        commands
            .flat_map(|(name, syntax, summary)| [name.to_string(), syntax, summary.to_string()])
            .collect()
    }

    /// The commands in `text`: one a line, but that quotes may span lines.
    #[wasm_bindgen(js_name = commands)]
    pub fn split(text: &str) -> Vec<String> {
        super::split_commands(text)
    }
}
