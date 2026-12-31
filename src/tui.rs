//! `mq-kv tui`: browses the keys of a running server and runs commands.
//!
//! It is a client like any other, over the protocol, so it works on a server of
//! this machine or of another, but not yet over TLS.

mod app;
mod client;
mod view;

use std::io;
use std::time::{Duration, Instant};

use clap::Parser;
use ratatui::crossterm::event::{self, Event, KeyEventKind};

use app::App;
use client::Client;

/// How often what changes by itself, such as the time a key has left, is read.
const REFRESH: Duration = Duration::from_secs(2);

/// Browses the keys of a running mq-kv
#[derive(Parser)]
#[command(name = "mq-kv tui")]
struct Options {
    /// Where the server listens
    #[arg(value_name = "ADDR", default_value = "127.0.0.1:6380")]
    addr: String,
    /// The user to log in as, with --pass
    #[arg(long, value_name = "NAME", requires = "pass")]
    user: Option<String>,
    /// The password
    #[arg(
        long,
        value_name = "PASSWORD",
        env = "MQKV_PASSWORD",
        hide_env_values = true
    )]
    pass: Option<String>,
}

/// Runs it with what follows `tui` on the command line.
pub fn run(args: Vec<String>) -> io::Result<()> {
    let options = match Options::try_parse_from(std::iter::once("tui".to_string()).chain(args)) {
        Ok(options) => options,
        // Help is not a failure.
        Err(e) if !e.use_stderr() => return e.print(),
        Err(e) => return Err(io::Error::other(e.to_string())),
    };
    let login = options
        .pass
        .map(|pass| options.user.into_iter().chain([pass]).collect());
    let mut app = App::new(Client::connect(&options.addr, login)?);
    app.reload()?;

    let mut terminal = ratatui::try_init()?;
    let result = serve(&mut terminal, &mut app);
    ratatui::restore();
    result
}

fn serve(terminal: &mut ratatui::DefaultTerminal, app: &mut App) -> io::Result<()> {
    let mut refreshed = Instant::now();

    while !app.done {
        terminal.draw(|frame| view::draw(frame, app))?;

        if event::poll(REFRESH.saturating_sub(refreshed.elapsed()))? {
            if let Event::Key(key) = event::read()?
                && key.kind == KeyEventKind::Press
            {
                app.key(key);
            }
        } else {
            app.tick();
            refreshed = Instant::now();
        }
    }

    Ok(())
}
