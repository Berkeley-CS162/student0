// Shared test infrastructure. Each test binary compiles this independently,
// so some items appear unused in binaries that don't use them.
#![allow(dead_code, unused_imports)]

pub mod cluster;
pub mod kv;
pub mod linearizability;
pub mod lock;
pub mod raft;
pub mod sim;
pub mod trace;

use std::cell::Cell;

use rand::Rng;

pub use cluster::TestCluster;
pub use kvsrv_lib::rpc::NetworkConfig;

thread_local! {
    static NEXT_CLIENT_ID: Cell<usize> = const { Cell::new(100) };
}

/// Allocate a fresh client ID. IDs start at 100 so they never collide with
/// server indices.
pub fn next_client_id() -> usize {
    NEXT_CLIENT_ID.with(|c| {
        let id = c.get();
        c.set(id + 1);
        id
    })
}

fn reset_client_ids() {
    NEXT_CLIENT_ID.with(|c| c.set(100));
}

/// Simulated host name for a client or server ID.
pub fn host_name(id: usize) -> String {
    if id < 100 {
        format!("node-{id}")
    } else {
        format!("client-{id}")
    }
}

/// Generate a random lowercase alphabetic string of length `n`.
pub fn rand_string(n: usize) -> String {
    let mut rng = kvsrv::rand::rng();
    (0..n)
        .map(|_| rng.random_range(b'a'..=b'z') as char)
        .collect()
}
