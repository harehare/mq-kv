//! An in-memory key-value store that speaks the Redis protocol.

#![warn(missing_docs)]
// Only the modules marked below may use it; anywhere else it does not compile.
#![deny(unsafe_code)]

pub mod acl;
pub mod address;
pub mod aof;
pub mod backup;
pub mod cluster;
pub mod collections;
pub mod command;
pub mod config_file;
pub mod db;
pub mod dict;
#[allow(unsafe_code)]
pub mod entry;
pub mod eviction;
pub mod expiry;
pub mod footprint;
/// Places as numbers.
pub mod geohash;
/// Glob matching for key and channel patterns.
pub mod glob;
pub mod hash;
pub mod histogram;
pub mod intset;
pub mod keyspace;
pub mod lazyfree;
pub mod list;
pub mod markdown;
#[allow(unsafe_code)]
pub mod memory;
pub mod migrate;
pub mod pack;
pub mod pathhash;
pub mod position;
#[allow(unsafe_code)]
pub mod prefetch;
#[allow(unsafe_code)]
pub mod ranked;
pub mod rdb;
pub mod recall;
pub mod replication;
pub mod resp;
mod sandbox;
pub mod server;
pub mod slot;
pub mod stats;
pub mod stream;
pub mod text;
pub mod time;
pub mod transport;
pub mod writer;

#[global_allocator]
static ALLOCATOR: memory::Counting = memory::Counting;
