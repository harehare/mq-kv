//! The file the view of a cluster is kept in. Syncing it takes milliseconds, so
//! where only one reply has to wait for that, another thread does it.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;

use mio::Waker;

use crate::cluster::write_file;

/// Where writes are numbered from 1, in the order they were asked for.
#[derive(Default)]
struct Progress {
    /// The last one tried.
    done: u64,
    /// One has failed since this was last asked.
    failed: Option<io::Error>,
}

#[derive(Default)]
struct Shared {
    progress: Mutex<Progress>,
    moved: Condvar,
}

impl Shared {
    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct Order {
    number: u64,
    text: String,
    waker: Arc<Waker>,
}

/// Writes the file, never two at a time.
pub(super) struct NodeFile {
    path: PathBuf,
    /// The thread, once there has been something for it.
    orders: Option<Sender<Order>>,
    shared: Arc<Shared>,
    /// The number of the last write asked of the thread.
    asked: u64,
}

impl NodeFile {
    pub fn new(path: PathBuf) -> Self {
        NodeFile {
            path,
            orders: None,
            shared: Arc::default(),
            asked: 0,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Writes `text` before returning, after whatever the thread still has.
    pub fn write(&self, text: &str) -> io::Result<()> {
        self.wait();
        write_file(&self.path, text)
    }

    /// Has `text` written while the caller goes on, and wakes `waker` once it is.
    /// The number is what `done` reaches then.
    pub fn write_behind(&mut self, text: String, waker: Arc<Waker>) -> u64 {
        self.asked += 1;
        let order = Order {
            number: self.asked,
            text,
            waker,
        };
        let (path, shared) = (&self.path, &self.shared);
        let orders = self
            .orders
            .get_or_insert_with(|| writer(path.clone(), Arc::clone(shared)));
        // The thread ends only when this sender is dropped.
        orders.send(order).expect("the writer of the node file");
        self.asked
    }

    /// How far the thread has got.
    pub fn done(&self) -> u64 {
        self.shared.progress().done
    }

    /// Why the thread could not write, if it could not since this was last asked.
    pub fn take_failure(&self) -> Option<io::Error> {
        self.shared.progress().failed.take()
    }

    /// Waits for the thread to have nothing left.
    fn wait(&self) {
        let mut progress = self.shared.progress();

        while progress.done < self.asked {
            progress = self
                .shared
                .moved
                .wait(progress)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

impl Drop for NodeFile {
    fn drop(&mut self) {
        self.wait();
    }
}

fn writer(path: PathBuf, shared: Arc<Shared>) -> Sender<Order> {
    let (orders, waiting) = channel::<Order>();

    thread::spawn(move || {
        while let Ok(mut order) = waiting.recv() {
            // Only the newest is worth writing.
            while let Ok(newer) = waiting.try_recv() {
                order = newer;
            }

            let written = write_file(&path, &order.text);
            let mut progress = shared.progress();
            progress.done = order.number;
            progress.failed = written.err().or(progress.failed.take());
            drop(progress);
            shared.moved.notify_all();
            let _ = order.waker.wake();
        }
    });

    orders
}
