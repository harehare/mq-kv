//! Looking a log over without a server, and mending it if asked to.

use std::fmt;
use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use super::Checksum;
use super::disk::{options, sibling, sync_dir};
use super::replay::{Commands, Damage, replay_from};
use crate::db::Databases;

/// How to mend a damaged log. What it was is kept beside it either way.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Fix {
    /// Drops everything from the damage on.
    Cut,
    /// Keeps all, with what was changed, if every command can still be read.
    Keep,
}

impl FromStr for Fix {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "cut" => Ok(Self::Cut),
            "keep" => Ok(Self::Keep),
            _ => Err("--fix takes cut or keep"),
        }
    }
}

/// What there is to say about a log.
#[derive(Debug)]
pub struct Report {
    /// Bytes in the file.
    pub size: u64,
    /// Bytes from the start that can be used.
    pub good: u64,
    /// Bytes from the start that checksums cover.
    pub covered: u64,
    /// Commands in the good part.
    pub commands: u64,
    /// Keys these come to.
    pub keys: usize,
    /// What is wrong, if a server would not start with it.
    pub damage: Option<String>,
    /// Whether every command can be read all the same, so that `Fix::Keep` works.
    pub readable: bool,
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { size, good, .. } = self;
        writeln!(f, "{size} bytes, {} covered by checksums", self.covered)?;
        write!(
            f,
            "{} commands in the first {good} bytes come to {} keys",
            self.commands, self.keys
        )?;
        let rest = size - good;

        match &self.damage {
            None if rest == 0 => write!(f, "\nok"),
            None => write!(
                f,
                "\nok, but for {rest} bytes of an unfinished command at the end, which a start drops"
            ),
            Some(damage) => {
                write!(f, "\n{damage}\n--fix cut drops the last {rest} bytes")?;

                if self.readable {
                    write!(
                        f,
                        "\n--fix keep drops nothing: every command can be read, though a value may be wrong"
                    )?;
                }

                Ok(())
            }
        }
    }
}

/// Reads the log as a start would. If `lenient`, wrong checksums are passed over.
fn look(log: impl Read, lenient: bool, copy: Option<&mut dyn Write>) -> io::Result<Report> {
    let mut commands = Commands::new(log);
    commands.lenient = lenient;
    commands.copy = copy;
    let mut dbs = Databases::default();
    let (good, damage) = match replay_from(&mut dbs, &mut commands) {
        Ok((good, _)) => (good, None),
        Err(e) => match e.get_ref().and_then(|e| e.downcast_ref::<Damage>()) {
            Some(damage) => (damage.cut, Some(damage.to_string())),
            None => return Err(e),
        },
    };
    Ok(Report {
        size: good,
        good,
        covered: commands.checked,
        commands: commands.read,
        keys: dbs.iter().map(|(_, db)| db.dict.len()).sum(),
        readable: damage.is_none(),
        damage,
    })
}

/// Keeps what a log was as `PATH.damaged`, never in place of an older one.
fn keep_original(path: &Path) -> io::Result<PathBuf> {
    let kept = sibling(path, ".damaged");
    let mut copy = options().create_new(true).open(&kept).map_err(|e| {
        let kept = kept.display();
        io::Error::new(e.kind(), format!("cannot keep the original as {kept}: {e}"))
    })?;
    io::copy(&mut File::open(path)?, &mut copy)?;
    copy.sync_all()?;
    Ok(kept)
}

/// Writes every command to a new file, which then takes the place of the old.
fn write_anew(path: &Path) -> io::Result<()> {
    struct Sealed<W> {
        out: W,
        sum: Checksum,
    }

    impl<W: Write> Write for Sealed<W> {
        /// Gets one whole command at a time.
        fn write(&mut self, command: &[u8]) -> io::Result<usize> {
            let mut commands = command.to_vec();
            self.sum.cover(&mut commands);
            self.out.write_all(&commands)?;
            Ok(command.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            let mut last = Vec::new();
            self.sum.seal(&mut last);
            self.out.write_all(&last)?;
            self.out.flush()
        }
    }

    let temp = sibling(path, ".fixed");
    let file = options().truncate(true).open(&temp)?;
    let mut sealed = Sealed {
        out: BufWriter::new(&file),
        sum: Checksum::default(),
    };
    look(File::open(path)?, true, Some(&mut sealed))?;
    sealed.flush()?;
    drop(sealed);
    file.sync_all()?;
    std::fs::rename(temp, path)
}

/// Looks over the log at `path`. Nothing is changed.
pub fn check(path: &Path) -> io::Result<Report> {
    let file = File::open(path)?;
    let size = file.metadata()?.len();
    let mut report = look(&file, false, None)?;
    report.size = size;

    if report.damage.is_some() {
        report.readable = look(File::open(path)?, true, None)?.readable;
    }

    if report.good < size {
        // Without what was read of the rest.
        let good = look(File::open(path)?.take(report.good), false, None)?;
        report.commands = good.commands;
        report.keys = good.keys;
    }

    Ok(report)
}

/// Mends the log at `path`, and returns where the original is, or `None` if there
/// was nothing to mend. No server may be using it.
pub fn fix(path: &Path, how: Fix) -> io::Result<Option<PathBuf>> {
    let path = &path.canonicalize()?;
    let lock = options().open(sibling(path, ".lock"))?;
    lock.try_lock()
        .map_err(|e| io::Error::other(format!("a server is using it: {e}")))?;
    let report = check(path)?;

    if report.good == report.size {
        return Ok(None);
    }

    if how == Fix::Keep && !report.readable {
        return Err(io::Error::other(
            "not every command can be read, so only --fix cut can mend it",
        ));
    }

    let kept = keep_original(path)?;

    match how {
        Fix::Cut => {
            let file = options().open(path)?;
            file.set_len(report.good)?;
            file.sync_all()?;
        }
        Fix::Keep => write_anew(path)?,
    }

    sync_dir(path)?;
    Ok(Some(kept))
}
