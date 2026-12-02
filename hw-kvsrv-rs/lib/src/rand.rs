//! Deterministic randomness.
//!
//! Tests are reproducible from a seed (`KVSRV_SEED=<n> cargo test ...`), but
//! only if every random choice comes from here. Use [`rng()`] exactly like
//! `rand::rng()`:
//!
//! ```ignore
//! use rand::Rng;
//! let ms = kvsrv_lib::rand::rng().random_range(400..800);
//! ```

use std::cell::RefCell;

use rand::{RngCore, SeedableRng, rngs::StdRng};

thread_local! {
    // The whole simulation runs on one thread, so a thread-local RNG is
    // shared by every simulated node and the test itself.
    static RNG: RefCell<StdRng> = RefCell::new(StdRng::seed_from_u64(0));
}

/// Handle to the simulation's random number generator.
#[derive(Clone, Copy, Debug, Default)]
pub struct SimRng;

/// Return a handle to the simulation's random number generator.
pub fn rng() -> SimRng {
    SimRng
}

#[doc(hidden)]
pub fn seed(seed: u64) {
    RNG.with(|r| *r.borrow_mut() = StdRng::seed_from_u64(seed));
}

impl RngCore for SimRng {
    fn next_u32(&mut self) -> u32 {
        RNG.with(|r| r.borrow_mut().next_u32())
    }

    fn next_u64(&mut self) -> u64 {
        RNG.with(|r| r.borrow_mut().next_u64())
    }

    fn fill_bytes(&mut self, dst: &mut [u8]) {
        RNG.with(|r| r.borrow_mut().fill_bytes(dst))
    }
}
