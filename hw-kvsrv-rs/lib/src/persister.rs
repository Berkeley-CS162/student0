//! Crash-safe storage for a single node.

use std::sync::{Arc, Mutex};

/// Stores one blob of bytes that survives crashes and restarts of the node
/// that owns it. Each `save` atomically replaces the previous contents.
///
/// The test harness keeps the `Persister` alive across a crash and hands the
/// same one to the restarted node, so anything not saved here is lost.
///
/// ```
/// use kvsrv_lib::persister::Persister;
///
/// let p = Persister::new();
/// p.save(br#"{"term":1}"#);
/// assert_eq!(p.read(), br#"{"term":1}"#);
/// ```
#[derive(Clone, Default)]
pub struct Persister {
    data: Arc<Mutex<Vec<u8>>>,
}

impl Persister {
    pub fn new() -> Self {
        Self::default()
    }

    /// Atomically replace any previously saved state.
    pub fn save(&self, data: &[u8]) {
        *self.data.lock().unwrap() = data.to_vec();
    }

    /// Return the last saved state, or an empty vector if nothing was saved.
    pub fn read(&self) -> Vec<u8> {
        self.data.lock().unwrap().clone()
    }
}
