use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::Rng;
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status};

use kvsrv::kv_raft::RSM;
use kvsrv::kv_raft::raft::Raft;
use kvsrv::persister::Persister;
use kvsrv::proto::kv::kv_service_server::KvServiceServer;
use kvsrv::proto::raft::RaftServiceClient;
use kvsrv::proto::raft::raft_service_server::RaftServiceServer;
use kvsrv::rpc::{Channel as SimChannel, connect_raw, faults, serve};
use kvsrv::timeline::{self, Color, SpanId};
use kvsrv_lib::test_hooks::test_hooks_client::TestHooksClient;
use kvsrv_lib::test_hooks::test_hooks_server::{TestHooks, TestHooksServer};
use kvsrv_lib::test_hooks::*;

use super::linearizability::annotate;
use super::sim::{self, HostFactory};
use super::{NetworkConfig, host_name};

#[derive(Clone, Copy)]
enum NodeKind {
    RaftOnly,
    KvRaft,
}

/// Lets the test inspect a node's Raft state. Bypasses fault injection.
struct Hooks(Arc<Raft>);

#[tonic::async_trait]
impl TestHooks for Hooks {
    async fn get_state(&self, _: Request<Empty>) -> Result<Response<StateReply>, Status> {
        let (term, is_leader) = self.0.get_state().await;
        Ok(Response::new(StateReply { term, is_leader }))
    }

    async fn submit(
        &self,
        request: Request<SubmitRequest>,
    ) -> Result<Response<SubmitReply>, Status> {
        let reply = match self.0.submit(&request.into_inner().command).await {
            Some((index, term)) => SubmitReply {
                accepted: true,
                index: index as u64,
                term,
            },
            None => SubmitReply::default(),
        };
        Ok(Response::new(reply))
    }

    async fn get_committed(
        &self,
        request: Request<CommittedRequest>,
    ) -> Result<Response<CommittedReply>, Status> {
        let index = request.into_inner().index as usize;
        let command = self.0.get_committed(index).await;
        Ok(Response::new(CommittedReply { command }))
    }

    async fn debug_state(&self, _: Request<Empty>) -> Result<Response<DebugStateReply>, Status> {
        Err(Status::unimplemented(
            "debug_state is only used by staff tests",
        ))
    }
}

thread_local! {
    /// The running Raft instance of each live node, for the role monitor.
    static RAFTS: RefCell<HashMap<usize, Arc<Raft>>> = RefCell::new(HashMap::new());
}

fn node_factory(i: usize, n: usize, kind: NodeKind, persister: Persister) -> HostFactory {
    Box::new(move || {
        let persister = persister.clone();
        Box::pin(async move {
            let me = host_name(i);
            let peers = (0..n)
                .map(|j| RaftServiceClient::new(SimChannel::new(&me, host_name(j))))
                .collect();
            let raft = Raft::new(i, peers, persister);
            RAFTS.with(|r| r.borrow_mut().insert(i, raft.clone()));
            let router = Server::builder()
                .add_service(RaftServiceServer::from_arc(raft.clone()))
                .add_service(TestHooksServer::new(Hooks(raft.clone())));
            let router = match kind {
                NodeKind::RaftOnly => router,
                NodeKind::KvRaft => router.add_service(KvServiceServer::from_arc(RSM::new(raft))),
            };
            serve(router)
                .await
                .map_err(|e| e as Box<dyn std::error::Error>)
        })
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Down,
    Up { term: u64, leader: bool },
}

/// Every 10ms of simulated time, ask each live node for `get_state()` and
/// draw its term/leadership (or "crashed") as bars on its "Server i role"
/// row, so the failure timeline is useful even without any logging.
async fn role_monitor(n: usize) {
    let mut current: Vec<Option<(Role, SpanId)>> = vec![None; n];
    loop {
        for i in 0..n {
            let raft = RAFTS.with(|r| r.borrow().get(&i).cloned());
            let role = match raft {
                // Not started yet: nothing to draw.
                None if current[i].is_none() => continue,
                None => Role::Down,
                Some(raft) => {
                    let (term, leader) = raft.get_state().await;
                    // The node may have crashed while we waited.
                    let same =
                        RAFTS.with(|r| r.borrow().get(&i).is_some_and(|x| Arc::ptr_eq(x, &raft)));
                    if same {
                        Role::Up { term, leader }
                    } else {
                        Role::Down
                    }
                }
            };
            if current[i].map(|(r, _)| r) == Some(role) {
                continue;
            }
            if let Some((_, span)) = current[i].take() {
                timeline::end(span);
            }
            let (description, color) = match role {
                Role::Down => ("crashed".to_string(), Color::Down),
                Role::Up { term, leader: true } => (format!("leader, term {term}"), Color::Leader),
                Role::Up {
                    term,
                    leader: false,
                } => (format!("term {term}"), Color::Follower),
            };
            let span = timeline::begin(
                format!("Server {i} role"),
                description,
                "from get_state()".into(),
                color,
            );
            current[i] = Some((role, span));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A cluster of `n` simulated nodes.
pub struct TestCluster {
    pub n: usize,
    alive: Mutex<Vec<bool>>,
    hooks: Vec<Channel>,
    /// Open "Network" timeline bars (disconnects, partitions).
    network_bars: Mutex<HashMap<String, SpanId>>,
}

impl TestCluster {
    /// Cluster of `n` nodes on a reliable network.
    pub async fn new(n: usize) -> Arc<Self> {
        Self::new_kvraft(n).await
    }

    /// Cluster of `n` nodes on a custom network config.
    pub async fn new_with(n: usize, config: NetworkConfig) -> Arc<Self> {
        Self::new_kvraft_with(n, config).await
    }

    /// Raft-only cluster of `n` nodes on a reliable network.
    pub async fn new_raft(n: usize) -> Arc<Self> {
        Self::build(n, NetworkConfig::reliable(), NodeKind::RaftOnly).await
    }

    /// Raft-only cluster of `n` nodes on a custom network config.
    pub async fn new_raft_with(n: usize, config: NetworkConfig) -> Arc<Self> {
        Self::build(n, config, NodeKind::RaftOnly).await
    }

    /// KVRaft cluster of `n` nodes on a reliable network.
    pub async fn new_kvraft(n: usize) -> Arc<Self> {
        Self::build(n, NetworkConfig::reliable(), NodeKind::KvRaft).await
    }

    /// KVRaft cluster of `n` nodes on a custom network config.
    pub async fn new_kvraft_with(n: usize, config: NetworkConfig) -> Arc<Self> {
        Self::build(n, config, NodeKind::KvRaft).await
    }

    async fn build(n: usize, config: NetworkConfig, kind: NodeKind) -> Arc<Self> {
        faults::set_config(config);
        RAFTS.with(|r| r.borrow_mut().clear());
        for i in 0..n {
            sim::add_host(&host_name(i), node_factory(i, n, kind, Persister::new())).await;
        }
        tokio::spawn(role_monitor(n));
        Arc::new(TestCluster {
            n,
            alive: Mutex::new(vec![true; n]),
            hooks: (0..n).map(|i| connect_raw(&host_name(i))).collect(),
            network_bars: Mutex::new(HashMap::new()),
        })
    }

    /// Test-hooks client for node `i`, or `None` if it is dead.
    pub fn hooks(&self, i: usize) -> Option<TestHooksClient<Channel>> {
        self.is_alive(i)
            .then(|| TestHooksClient::new(self.hooks[i].clone()))
    }

    /// Change drop rates and delays for every RPC in the cluster.
    pub fn set_network(&self, config: NetworkConfig) {
        annotate(format!("network: {config:?}"));
        faults::set_config(config);
    }

    /// Drop RPCs from client (or node) `from` to node `to`.
    pub fn block(&self, from: usize, to: usize) {
        faults::block(&host_name(from), &host_name(to));
    }

    /// Undo [`block`](Self::block).
    pub fn unblock(&self, from: usize, to: usize) {
        faults::unblock(&host_name(from), &host_name(to));
    }

    /// Isolate node `i` from all other nodes (both directions).
    pub fn disconnect(&self, i: usize) {
        self.open_bar(format!("disconnect {i}"));
        self.isolate(i);
    }

    fn isolate(&self, i: usize) {
        for j in self.others(i) {
            self.block(i, j);
            self.block(j, i);
        }
    }

    /// Undo [`disconnect`](Self::disconnect).
    pub fn reconnect(&self, i: usize) {
        self.close_bar(&format!("disconnect {i}"));
        for j in self.others(i) {
            self.unblock(i, j);
            self.unblock(j, i);
        }
    }

    /// Start a bar on the timeline's "Network" row (no-op if already open).
    fn open_bar(&self, description: String) {
        let mut bars = self.network_bars.lock().unwrap();
        if !bars.contains_key(&description) {
            let span = timeline::begin(
                "Network".into(),
                description.clone(),
                String::new(),
                Color::Fault,
            );
            bars.insert(description, span);
        }
    }

    fn close_bar(&self, description: &str) {
        if let Some(span) = self.network_bars.lock().unwrap().remove(description) {
            timeline::end(span);
        }
    }

    /// Block all traffic between the two groups.
    pub fn partition(&self, group_a: &[usize], group_b: &[usize]) {
        self.open_bar(format!("partition {group_a:?} | {group_b:?}"));
        for &a in group_a {
            for &b in group_b {
                self.block(a, b);
                self.block(b, a);
            }
        }
    }

    /// Remove every block (partitions, disconnects, blocked clients).
    pub fn heal(&self) {
        for (_, span) in self.network_bars.lock().unwrap().drain() {
            timeline::end(span);
        }
        faults::unblock_all();
    }

    /// Crash node `i`. Its persisted state is kept for `restart`.
    pub async fn kill(&self, i: usize) {
        let was_alive = std::mem::replace(&mut self.alive.lock().unwrap()[i], false);
        self.isolate(i);
        if was_alive {
            annotate(format!("crash {i}"));
            RAFTS.with(|r| r.borrow_mut().remove(&i));
            sim::crash(&host_name(i)).await;
        }
    }

    /// Restart node `i` from its persisted state and reconnect it.
    pub async fn restart(&self, i: usize) {
        annotate(format!("restart {i}"));
        sim::bounce(&host_name(i)).await;
        self.alive.lock().unwrap()[i] = true;
        self.reconnect(i);
    }

    pub fn is_alive(&self, i: usize) -> bool {
        self.alive.lock().unwrap()[i]
    }

    /// All node indices except `exclude`.
    pub fn others(&self, exclude: usize) -> Vec<usize> {
        (0..self.n).filter(|&i| i != exclude).collect()
    }

    pub async fn kill_all(&self) {
        for i in 0..self.n {
            self.kill(i).await;
        }
    }

    pub async fn restart_all(&self) {
        for i in 0..self.n {
            self.restart(i).await;
        }
    }

    pub async fn restart_dead(&self) {
        for i in 0..self.n {
            if !self.is_alive(i) {
                self.restart(i).await;
            }
        }
    }

    /// Randomly kill and restart nodes (keeping at least `min_alive` up)
    /// until `done` is set, then restart every dead node.
    pub fn spawn_chaos(
        self: &Arc<Self>,
        done: Arc<AtomicBool>,
        min_alive: usize,
    ) -> JoinHandle<()> {
        let ts = self.clone();
        tokio::spawn(async move {
            while !done.load(Ordering::SeqCst) {
                let (target, sleep_ms) = {
                    let mut rng = kvsrv::rand::rng();
                    (rng.random_range(0..ts.n), rng.random_range(25..100))
                };
                let alive_count = (0..ts.n).filter(|&i| ts.is_alive(i)).count();
                if ts.is_alive(target) && alive_count > min_alive {
                    ts.kill(target).await;
                } else if !ts.is_alive(target) {
                    ts.restart(target).await;
                }
                tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
            }
            ts.restart_dead().await;
        })
    }
}
