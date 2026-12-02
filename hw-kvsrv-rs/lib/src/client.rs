//! KV client types: `Version`, `Err`, and the `KvClient` trait.

use thiserror::Error;

/// Monotonically increasing version number for optimistic concurrency control.
/// Version 0 means "key does not exist"; the first successful put sets it to 1.
pub type Version = u64;

/// RPC error codes returned by KV servers and clients.
///
/// - `NoKey` — key does not exist (get) or version was non-zero for a missing key (put).
/// - `Version` — put's version didn't match the server's current version.
/// - `Maybe` — client retried after a network failure; the put may or may not have applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, Error)]
pub enum KVError {
    #[error("ErrNoKey")]
    NoKey,
    #[error("ErrVersion")]
    Version,
    #[error("ErrMaybe")]
    Maybe,
}

/// Interface for a KV client, used by Lock and tests.
#[async_trait::async_trait]
pub trait KvClient: Send + Sync {
    async fn get(&self, key: &str) -> Result<(String, Version), KVError>;
    async fn put(&self, key: &str, value: &str, version: Version) -> Result<(), KVError>;
}
