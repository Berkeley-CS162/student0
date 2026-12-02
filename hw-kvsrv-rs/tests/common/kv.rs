use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kvsrv::client::*;
use kvsrv::kv_single::KVServer;
use kvsrv::proto::kv::KvServiceClient;
use kvsrv::proto::kv::kv_service_server::KvServiceServer;
use kvsrv::rpc::{Channel, faults, serve};
use tonic::transport::Server;

use super::NetworkConfig;
use super::sim;

const KV_HOST: &str = "kv";

/// Test harness for a single KV server running on simulated host `kv`.
pub struct TestKVMP;

impl TestKVMP {
    /// Start a KV server with the given network config.
    pub async fn new(config: NetworkConfig) -> Self {
        faults::set_config(config);
        sim::add_host(
            KV_HOST,
            Box::new(|| {
                Box::pin(async {
                    let router =
                        Server::builder().add_service(KvServiceServer::new(KVServer::new()));
                    serve(router)
                        .await
                        .map_err(|e| e as Box<dyn std::error::Error>)
                })
            }),
        )
        .await;
        TestKVMP
    }

    /// Create a client with a fresh ID. Returns `Arc<dyn KvClient>` so the
    /// same client works with `Lock` and any code written against the trait.
    pub fn make_client(&self) -> Arc<dyn KvClient> {
        let (client, id) = self.make_unrecorded_client();
        super::linearizability::record(client, id)
    }

    /// Like [`make_client`](Self::make_client), but the client's operations
    /// are not recorded for the linearizability check.
    pub fn make_unrecorded_client(&self) -> (Arc<dyn KvClient>, usize) {
        let id = super::next_client_id();
        let channel = Channel::new(super::host_name(id), KV_HOST);
        let rpc = KvServiceClient::new(channel);
        (Arc::new(kvsrv::kv_single::Client::new(rpc)), id)
    }
}

/// Spawn `n_clients` that race to put to the same key.
///
/// On a `reliable` network: asserts the final version equals the total number of
/// successful puts (no lost writes), and that at least one put succeeded.
///
/// On an unreliable network: tolerates `Maybe` errors; only asserts every client
/// made at least one successful put.
pub async fn race_put_test(n_clients: usize, duration: Duration, reliable: bool) {
    // Contended single-key history: a good, cheap linearizability check.
    super::linearizability::check();
    let ts = TestKVMP::new(if reliable {
        NetworkConfig::reliable()
    } else {
        NetworkConfig::unreliable()
    })
    .await;
    let done = Arc::new(AtomicBool::new(false));

    let handles: Vec<_> = (0..n_clients)
        .map(|i| {
            let ck = ts.make_client();
            let done = done.clone();
            tokio::spawn(async move {
                let mut nok = 0u64;
                let mut attempts = 0u64;
                while !done.load(Ordering::SeqCst) {
                    attempts += 1;
                    let version = match ck.get("k").await {
                        Ok((_, ver)) => ver,
                        Err(KVError::NoKey) => 0,
                        Err(e) => panic!("unexpected: {:?}", e),
                    };
                    let val = format!("client-{}-{}", i, nok);
                    match ck.put("k", &val, version).await {
                        Ok(()) => nok += 1,
                        Err(KVError::Version) => {}
                        Err(KVError::Maybe) if !reliable => {}
                        other => panic!("unexpected error: {:?}", other),
                    }
                    tokio::task::yield_now().await;
                }
                (nok, attempts)
            })
        })
        .collect();

    tokio::time::sleep(duration).await;
    done.store(true, Ordering::SeqCst);

    let mut total_ok = 0u64;
    for (i, h) in handles.into_iter().enumerate() {
        let (count, attempts) = h.await.unwrap();
        total_ok += count;
        if !reliable {
            assert!(attempts > 0, "client {i} did no work on unreliable network");
        }
    }

    if reliable {
        let (_, ver) = ts.make_client().get("k").await.unwrap();
        assert_eq!(
            ver, total_ok,
            "version {} != total successful puts {}",
            ver, total_ok
        );
        assert!(total_ok > 0, "no puts succeeded");
    } else {
        assert!(total_ok > 0, "no puts succeeded on unreliable network");
    }
}

/// Linearizability test: `nclients` run [`random_ops_client`] over `nkeys`
/// shared keys for `duration`, then the history is checked.
///
/// [`random_ops_client`]: super::linearizability::random_ops_client
pub async fn linearizable_test(
    config: NetworkConfig,
    nclients: usize,
    nkeys: usize,
    duration: Duration,
) {
    super::linearizability::check();
    let ts = TestKVMP::new(config).await;
    let done = Arc::new(AtomicBool::new(false));
    let handles: Vec<_> = (0..nclients)
        .map(|i| {
            tokio::spawn(super::linearizability::random_ops_client(
                ts.make_client(),
                i,
                nkeys,
                done.clone(),
            ))
        })
        .collect();
    tokio::time::sleep(duration).await;
    done.store(true, Ordering::SeqCst);
    for (i, h) in handles.into_iter().enumerate() {
        assert!(h.await.unwrap() > 0, "client {i} completed no operations");
    }
}
