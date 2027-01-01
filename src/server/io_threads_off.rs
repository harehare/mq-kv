//! Stands in for `io_threads` without the `io-threads` feature. There is no value
//! of its type, so what the loop does with one is left out of the program.

use std::io;
use std::num::NonZeroUsize;
use std::sync::Arc;

use mio::{Token, Waker};

use crate::transport::Socket;

pub(super) enum IoThreads {}

/// What came of a write.
pub(super) struct Done {
    pub(super) token: Token,
    pub(super) bytes: Vec<u8>,
    pub(super) written: usize,
    pub(super) failed: bool,
}

impl IoThreads {
    pub(super) fn start(_: NonZeroUsize, _: &Arc<Waker>) -> io::Result<Option<Self>> {
        Ok(None)
    }

    pub(super) fn write(&self, _: Token, _: Arc<Socket>, _: Vec<u8>) {
        match *self {}
    }

    pub(super) fn done(&self) -> Vec<Done> {
        match *self {}
    }
}
