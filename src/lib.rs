//! An in-memory key-value store that speaks the Redis protocol.

#![warn(missing_docs)]

pub mod acl;
pub mod aof;
pub mod backup;
pub mod collections;
pub mod command;
pub mod db;
pub mod dict;
pub mod entry;
pub mod eviction;
/// Glob matching for key and channel patterns.
pub mod glob;
pub mod hash;
pub mod keyspace;
pub mod list;
pub mod markdown;
pub mod memory;
pub mod pack;
pub mod prefetch;
pub mod ranked;
pub mod recall;
pub mod replication;
pub mod resp;
pub mod server;
pub mod slot;
pub mod stats;
pub mod stream;
pub mod text;
pub mod transport;
pub mod writer;

#[global_allocator]
static ALLOCATOR: memory::Counting = memory::Counting;
