//! Putting a new file, with the data as it is, in the place of one that has
//! grown.

use std::fs::File;
use std::io::{self, Seek, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use super::disk::{options, sibling, sync_dir};
use super::{Aof, AutoRewrite, Checksum, snapshot};
use crate::db::Databases;
use crate::writer::FileWriter;

/// Wait after a failed rewrite before trying again unasked.
const RETRY_AFTER: Duration = Duration::from_secs(60);

pub(super) struct Rewriting {
    file: FileWriter<File>,
    /// Of what `file` is given.
    sum: Checksum,
    /// Commands logged since the data written there was whole. `None` until then:
    /// what changes meanwhile is written with it.
    since: Option<Vec<u8>>,
}

impl Aof {
    /// Whether a rewrite is in progress.
    pub fn is_rewriting(&self) -> bool {
        self.rewriting.is_some()
    }

    /// Ends the log, whole and on disk, and drops a rewrite that is going on.
    /// One that was still being started is given up, and what was at its path
    /// stays as it was.
    pub fn close(mut self) -> io::Result<()> {
        let synced = match self.is_starting() {
            true => Ok(()),
            false => self.sync(),
        };

        // Never to be finished, so only in the way.
        for left in [".rewrite", ".starting"] {
            let _ = std::fs::remove_file(sibling(&self.path, left));
        }

        synced
    }

    /// Whether the last rewrite could not be finished.
    pub fn rewrite_failed(&self) -> bool {
        self.failed_at.is_some()
    }

    /// Whether the file has grown enough to be rewritten.
    pub fn wants_rewrite(&self) -> bool {
        let AutoRewrite {
            min_size,
            percentage,
        } = self.auto;
        let growth = self.base_size.saturating_mul(percentage) / 100;
        percentage > 0
            && self.rewriting.is_none()
            && self.size >= min_size
            && self.size >= self.base_size.saturating_add(growth)
            && self.failed_at.is_none_or(|t| t.elapsed() >= RETRY_AFTER)
    }

    /// Rewrites the file from `dbs` as it is now, all at once.
    /// The caller has checked that no rewrite is running.
    pub fn start_rewrite(&mut self, dbs: &Databases, now: u64) {
        self.begin_rewrite();
        self.write_rewrite(snapshot(dbs, now));
        self.end_rewrite();
    }

    /// As `start_rewrite`, and waits for the new file to be in place.
    pub fn rewrite_now(&mut self, dbs: &Databases, now: u64) -> io::Result<()> {
        self.start_rewrite(dbs, now);

        while self.is_rewriting() {
            std::thread::sleep(Duration::from_millis(1));
            self.finish_rewrite()?;
        }

        match self.failed_at {
            None => Ok(()),
            Some(_) => Err(io::Error::other("the AOF could not be rewritten")),
        }
    }

    /// Starts a new file, to be given data by `write_rewrite`.
    /// The caller has checked that no rewrite is running.
    pub fn begin_rewrite(&mut self) {
        let temp = sibling(&self.path, ".rewrite");
        self.rewriting = Some(Rewriting {
            file: FileWriter::start(move || options().truncate(true).open(temp), Ok),
            sum: Checksum::default(),
            since: None,
        });
    }

    /// Adds encoded commands to the new file.
    pub fn write_rewrite(&mut self, mut commands: Vec<u8>) {
        if let Some(rewriting) = &mut self.rewriting {
            rewriting.sum.cover(&mut commands);
            rewriting.file.write(commands);
        }
    }

    /// Says that the new file has all data there is now, with what was appended.
    pub fn end_rewrite(&mut self) {
        if let Some(rewriting) = &mut self.rewriting {
            rewriting.file.end();
            rewriting.since = Some(Vec::new());
        }
    }

    /// Bytes given to `write_rewrite` that are not written yet.
    pub fn rewrite_waiting(&self) -> usize {
        self.rewriting.as_ref().map_or(0, |r| r.file.waiting())
    }

    /// Switches to the new file once it is written. A failure before the
    /// switch keeps the old file; an error here means durability is lost.
    pub fn finish_rewrite(&mut self) -> io::Result<()> {
        let Some(written) = self.rewriting.as_ref().and_then(|r| r.file.poll()) else {
            return Ok(());
        };

        // `since` is the tail of what the old file holds once this is done.
        self.commit()?;
        let Some(Rewriting { mut sum, since, .. }) = self.rewriting.take() else {
            return Ok(());
        };
        let mut since = since.unwrap_or_default();

        // What was rewritten holds only data.
        if let Some(position) = self.marked {
            position.encode(&mut since);
        }

        sum.add(&since);
        sum.seal(&mut since);
        let temp = sibling(&self.path, ".rewrite");
        let before = self.starting.as_deref();
        let switched = written.and_then(|mut file| {
            file.write_all(&since)?;
            file.sync_all()?;
            let size = file.stream_position()?;

            if let Some(before) = before {
                set_aside(&self.path, before)?;
            }

            std::fs::rename(&temp, &self.path)?;
            Ok((file, size))
        });

        match switched {
            Ok((file, size)) => {
                sync_dir(&self.path)?;

                if self.starting.take().is_some() {
                    let _ = std::fs::remove_file(sibling(&self.path, ".starting"));
                }
                // What the old file could not take is part of the new one, and
                // is not to be written after it.
                let pending = self.pending.len() as u64;
                self.written_whole();
                self.disk.switch_to(file, pending);
                self.sum = sum;
                self.bare = false;
                self.size = size;
                self.base_size = size;
                self.failed_at = None;
            }
            Err(e) => {
                eprintln!("mq-kv: AOF rewrite failed: {e}");
                let _ = std::fs::remove_file(temp);

                if self.starting.is_some() {
                    let _ = std::fs::remove_file(sibling(&self.path, ".starting"));
                }
                self.failed_at = Some(Instant::now());
            }
        }

        Ok(())
    }

    /// Bytes held for a rewrite that is going on.
    pub(super) fn rewrite_buffered(&self) -> usize {
        self.rewriting.as_ref().map_or(0, |r| {
            r.file.waiting() + r.since.as_ref().map_or(0, Vec::capacity)
        })
    }

    /// Keeps what is appended while the new file is written, to follow its data.
    pub(super) fn keep_for_rewrite(&mut self, from: usize) {
        if let Some(since) = self.rewriting.as_mut().and_then(|r| r.since.as_mut()) {
            since.extend_from_slice(&self.pending[from..]);
        }
    }
}

/// Keeps a log found at `path` as `before`, and takes away what was kept beside
/// it, which says nothing about the one to come.
fn set_aside(path: &Path, before: &Path) -> io::Result<()> {
    if std::fs::metadata(path).is_ok_and(|m| m.len() > 0) {
        // Linked where that works, so that `path` is never without a file.
        std::fs::hard_link(path, before).or_else(|_| std::fs::rename(path, before))?;
    }

    for beside in [".position", ".vote"] {
        match std::fs::remove_file(sibling(path, beside)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }

    Ok(())
}
