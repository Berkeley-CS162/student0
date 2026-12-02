//! End-to-end check that the linearizability checker catches a broken client.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use kvsrv::client::*;

use common::NetworkConfig;
use common::kv::TestKVMP;
use common::linearizability;
use common::sim;

// End to end: a broken client must be caught
/// Wraps a correct client but answers every get after the first from a
/// cache, so it returns stale values once other clients write.
struct StaleReadClient {
    inner: Arc<dyn KvClient>,
    cache: Mutex<HashMap<String, (String, Version)>>,
}

#[async_trait]
impl KvClient for StaleReadClient {
    async fn get(&self, key: &str) -> Result<(String, Version), KVError> {
        if let Some(hit) = self.cache.lock().unwrap().get(key) {
            return Ok(hit.clone());
        }
        let result = self.inner.get(key).await;
        if let Ok(v) = &result {
            self.cache
                .lock()
                .unwrap()
                .insert(key.to_string(), v.clone());
        }
        result
    }

    async fn put(&self, key: &str, value: &str, version: Version) -> Result<(), KVError> {
        self.inner.put(key, value, version).await
    }
}

#[test]
#[should_panic(expected = "is not linearizable")]
fn test_lin_detects_stale_reads_end_to_end() {
    sim::run(|| async {
        linearizability::check();
        let ts = TestKVMP::new(NetworkConfig::reliable()).await;
        let writer = ts.make_client();
        let (inner, id) = ts.make_unrecorded_client();
        let reader = linearizability::record(
            Arc::new(StaleReadClient {
                inner,
                cache: Mutex::new(HashMap::new()),
            }),
            id,
        );

        writer.put("k", "a", 0).await.unwrap();
        assert_eq!(reader.get("k").await.unwrap(), ("a".to_string(), 1));
        writer.put("k", "b", 1).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        // Stale: the test itself does not notice, the checker must.
        let _ = reader.get("k").await;
    });
}
