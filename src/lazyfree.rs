//! Freeing what is large away from the event loop, for `UNLINK` and flushing.

use std::sync::OnceLock;
use std::sync::mpsc::{self, Sender};

use crate::db::Value;

/// Values of up to this many elements are quicker to free than to send away.
const SMALL: usize = 1024;

/// The thread that frees, started by the first large value.
static FREEING: OnceLock<Option<Sender<Box<dyn Send>>>> = OnceLock::new();

fn start() -> Option<Sender<Box<dyn Send>>> {
    let (send, receive) = mpsc::channel::<Box<dyn Send>>();

    std::thread::Builder::new()
        .name("lazyfree".into())
        .spawn(move || receive.into_iter().for_each(drop))
        .ok()
        .map(|_| send)
}

fn elements(value: &Value) -> usize {
    match value {
        Value::Hash(hash) => hash.len(),
        Value::PathHash(paths) => paths.fields(),
        Value::List(list) => list.len(),
        Value::Set(set) => set.len(),
        Value::ZSet(set) => set.len(),
        Value::Stream(stream) => stream.log.len(),
        // Each is bounded in size.
        Value::Str(_) | Value::Markdown(_) | Value::Memory(_) => 0,
    }
}

/// Frees `value`, on another thread if that would take long. It counts towards
/// `maxmemory` until it is freed.
pub fn free(value: Value) {
    if elements(&value) > SMALL {
        send(value);
    }
}

/// Frees `what` on the other thread, or here if there is none.
pub fn send(what: impl Send + 'static) {
    if let Some(thread) = FREEING.get_or_init(start) {
        // What cannot be sent comes back and is freed here.
        let _ = thread.send(Box::new(what));
    }
}
