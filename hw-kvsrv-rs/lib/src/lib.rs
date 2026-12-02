//! # Modules
//!
//! - [`rpc`] — `Channel` (a gRPC channel to another node) and `serve`.
//! - [`client`] — `Version`, `KVError`, and the `KvClient` trait.
//! - [`persister`] — `Persister` for state that survives a crash.
//! - [`rand`] — deterministic random numbers. Use this instead of `rand::rng()`.
//! - [`timeline`] — `annotate` events to see them on a failing test's timeline.
//!
//! Everything runs inside a deterministic [turmoil](https://docs.rs/turmoil)
//! simulation: time is simulated, so always use `tokio::time` (never
//! `std::time::Instant` or `std::thread::sleep`).

pub mod client;
pub mod persister;
pub mod rand;
pub mod rpc;
pub mod timeline;

#[doc(hidden)]
pub mod test_hooks {
    tonic::include_proto!("test_hooks");
}
