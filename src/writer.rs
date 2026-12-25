//! Writing a large file on a thread of its own while it is being made.

use std::fs::File;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};

enum Message {
    Data(Vec<u8>),
    End,
}

/// A file being written. Dropped before `end`, it counts as failed.
pub struct FileWriter<T> {
    messages: Sender<Message>,
    waiting: Arc<AtomicUsize>,
    done: Receiver<io::Result<T>>,
}

impl<T: Send + 'static> FileWriter<T> {
    /// `open` makes the file, and `finish` gets it once it is whole and synced.
    pub fn start(
        open: impl FnOnce() -> io::Result<File> + Send + 'static,
        finish: impl FnOnce(File) -> io::Result<T> + Send + 'static,
    ) -> Self {
        let (messages, inbox) = channel();
        let (send, done) = channel();
        let waiting = Arc::new(AtomicUsize::new(0));
        let left = waiting.clone();
        std::thread::spawn(move || {
            let write = || {
                let mut file = open()?;

                loop {
                    match inbox.recv() {
                        Ok(Message::Data(data)) => {
                            file.write_all(&data)?;
                            left.fetch_sub(data.len(), Ordering::AcqRel);
                        }
                        Ok(Message::End) => break,
                        Err(_) => return Err(io::Error::other("abandoned")),
                    }
                }

                file.sync_all()?;
                finish(file)
            };
            let _ = send.send(write());
        });
        Self {
            messages,
            waiting,
            done,
        }
    }

    /// Adds to the file. A failure shows in `poll`.
    pub fn write(&self, data: Vec<u8>) {
        if !data.is_empty() {
            self.waiting.fetch_add(data.len(), Ordering::AcqRel);
            let _ = self.messages.send(Message::Data(data));
        }
    }

    /// Says that the file is whole.
    pub fn end(&self) {
        let _ = self.messages.send(Message::End);
    }

    /// Bytes not written yet.
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    /// The outcome, once there is one.
    pub fn poll(&self) -> Option<io::Result<T>> {
        match self.done.try_recv() {
            Ok(outcome) => Some(outcome),
            Err(TryRecvError::Empty) => None,
            Err(TryRecvError::Disconnected) => {
                Some(Err(io::Error::other("the writing thread died")))
            }
        }
    }
}
