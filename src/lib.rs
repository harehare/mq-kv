//! An in-memory key-value store that speaks the Redis protocol.

#![warn(missing_docs)]
// Only the modules marked below may use it; anywhere else it does not compile.
#![deny(unsafe_code)]
// A browser build leaves out the server, which is the only user of some of the rest.
#![cfg_attr(target_arch = "wasm32", allow(dead_code, unused_imports))]

pub mod acl;
pub mod address;
#[cfg(not(target_arch = "wasm32"))]
pub mod aof;
#[cfg(not(target_arch = "wasm32"))]
pub mod backup;
pub mod cluster;
pub mod collections;
pub mod command;
#[cfg(not(target_arch = "wasm32"))]
pub mod config_file;
pub mod db;
pub mod dict;
mod digest;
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
#[cfg(not(target_arch = "wasm32"))]
pub mod replication;
pub mod resp;
mod rewrite;
mod sandbox;
#[cfg(not(target_arch = "wasm32"))]
pub mod server;
pub mod slot;
pub mod stats;
pub mod stream;
pub mod text;
pub mod time;
#[cfg(not(target_arch = "wasm32"))]
pub mod transport;
#[cfg(not(target_arch = "wasm32"))]
pub mod writer;

#[global_allocator]
static ALLOCATOR: memory::Counting = memory::Counting;
