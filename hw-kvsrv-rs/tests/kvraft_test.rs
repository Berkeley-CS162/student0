mod common;

use common::sim;

use std::time::Duration;

use kvsrv::client::*;
use kvsrv::lock::Lock;

use common::lock::run_lock_clients;
use common::raft::{check_get, generic_test, put_at_least_once};
use common::{NetworkConfig, TestCluster, rand_string};

async fn run_lock_clients_kvraft(n_clients: usize, config: NetworkConfig, duration: Duration) {
    let ts = TestCluster::new_with(5, config).await;
    let clients = (0..n_clients).map(|_| ts.make_client()).collect();
    run_lock_clients(clients, duration).await;
}

#[test]
fn test_basic_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(3).await;
        let ck = ts.make_client();

        assert_eq!(ck.get("missing").await.unwrap_err(), KVError::NoKey);

        let ver = put_at_least_once(&*ck, "k", "v1", 0).await;
        assert_eq!(ver, 1);

        check_get(&*ck, "k", "v1", 1).await;

        let ver = put_at_least_once(&*ck, "k", "v2", 1).await;
        assert_eq!(ver, 2);

        check_get(&*ck, "k", "v2", 2).await;
    });
}

#[test]
fn test_concurrent_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(5).await;

        let mut handles = Vec::new();
        for cli in 0..5u64 {
            let ck = ts.make_client();
            handles.push(tokio::spawn(async move {
                let key = format!("key-{}", cli);
                let mut ver = put_at_least_once(&*ck, &key, "v0", 0).await;

                for i in 1..=5u64 {
                    let val = format!("v{}", i);
                    ver = put_at_least_once(&*ck, &key, &val, ver).await;
                }

                let (val, got_ver) = ck.get(&key).await.unwrap();
                assert_eq!(val, "v5");
                assert_eq!(got_ver, ver);
            }));
        }

        for h in handles {
            h.await.unwrap();
        }
    });
}

#[test]
fn test_leader_failure_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(3).await;
        let ck = ts.make_client();

        put_at_least_once(&*ck, "k", "v1", 0).await;
        check_get(&*ck, "k", "v1", 1).await;

        let leader = ts.find_leader().await.expect("no leader found");
        ts.kill(leader).await;

        put_at_least_once(&*ck, "k", "v2", 1).await;
        check_get(&*ck, "k", "v2", 2).await;
    });
}

#[test]
fn test_persist_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(5).await;
        let ck = ts.make_client();

        put_at_least_once(&*ck, "k", "v1", 0).await;
        check_get(&*ck, "k", "v1", 1).await;

        ts.kill_all().await;
        ts.restart_all().await;

        tokio::time::sleep(Duration::from_secs(2)).await;

        check_get(&*ck, "k", "v1", 1).await;
        put_at_least_once(&*ck, "k", "v2", 1).await;
        check_get(&*ck, "k", "v2", 2).await;
    });
}

#[test]
fn test_partition_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(5).await;
        let ck = ts.make_client();

        put_at_least_once(&*ck, "k", "v1", 0).await;

        ts.partition(&[0, 1, 2], &[3, 4]);

        let (ck_maj, ck_maj_id) = ts.make_client_with_id();
        for j in 3..5 {
            ts.block(ck_maj_id, j);
        }

        put_at_least_once(&*ck_maj, "k", "v2", 1).await;
        check_get(&*ck_maj, "k", "v2", 2).await;

        ts.heal();
        tokio::time::sleep(Duration::from_secs(2)).await;

        check_get(&*ck, "k", "v2", 2).await;
    });
}

#[test]
fn test_unreliable_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new_with(5, NetworkConfig::unreliable()).await;
        let ck = ts.make_client();

        let ver = put_at_least_once(&*ck, "k", "v1", 0).await;
        check_get(&*ck, "k", "v1", ver).await;

        let ver = put_at_least_once(&*ck, "k", "v2", ver).await;
        check_get(&*ck, "k", "v2", ver).await;
    });
}

#[test]
fn test_many_partitions_one_client_kvraft() {
    sim::run(|| async {
        generic_test(5, 1, true, false, true).await;
    });
}

#[test]
fn test_many_partitions_many_clients_kvraft() {
    sim::run(|| async {
        generic_test(5, 5, true, false, true).await;
    });
}

#[test]
fn test_persist_concurrent_kvraft() {
    sim::run(|| async {
        generic_test(5, 5, true, true, false).await;
    });
}

#[test]
fn test_persist_partition_kvraft() {
    sim::run(|| async {
        generic_test(5, 3, true, true, true).await;
    });
}

#[test]
fn test_lock_basic_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(3).await;
        let ck = ts.make_client();
        let name = rand_string(12);

        let mut lk = Lock::new(ck, &name);
        lk.acquire().await;
        lk.release().await;
    });
}

#[test]
fn test_lock_reacquire_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(3).await;
        let ck = ts.make_client();
        let name = rand_string(12);

        let mut lk = Lock::new(ck, &name);
        for _ in 0..10 {
            lk.acquire().await;
            lk.release().await;
        }
    });
}

#[test]
fn test_lock_mutual_exclusion_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(5).await;
        let clients = (0..3).map(|_| ts.make_client()).collect();
        run_lock_clients(clients, Duration::from_secs(6)).await;
    });
}

#[test]
fn test_lock_1_client_reliable_kvraft() {
    sim::run(|| async {
        run_lock_clients_kvraft(1, NetworkConfig::reliable(), Duration::from_secs(4)).await;
    });
}

#[test]
fn test_lock_2_clients_reliable_kvraft() {
    sim::run(|| async {
        run_lock_clients_kvraft(2, NetworkConfig::reliable(), Duration::from_secs(4)).await;
    });
}

#[test]
fn test_lock_5_clients_reliable_kvraft() {
    sim::run(|| async {
        run_lock_clients_kvraft(5, NetworkConfig::reliable(), Duration::from_secs(4)).await;
    });
}

#[test]
fn test_lock_1_client_unreliable_kvraft() {
    sim::run(|| async {
        run_lock_clients_kvraft(1, NetworkConfig::unreliable(), Duration::from_secs(4)).await;
    });
}

#[test]
fn test_lock_2_clients_unreliable_kvraft() {
    sim::run(|| async {
        run_lock_clients_kvraft(2, NetworkConfig::unreliable(), Duration::from_secs(4)).await;
    });
}

#[test]
fn test_lock_32_clients_reliable_kvraft() {
    sim::run(|| async {
        run_lock_clients_kvraft(32, NetworkConfig::reliable(), Duration::from_secs(6)).await;
    });
}

#[test]
fn test_lock_8_clients_unreliable_kvraft() {
    sim::run(|| async {
        run_lock_clients_kvraft(8, NetworkConfig::unreliable(), Duration::from_secs(8)).await;
    });
}

#[test]
fn test_lock_with_leader_failure_kvraft() {
    sim::run(|| async {
        let ts = TestCluster::new(5).await;
        let ck = ts.make_client();
        let name = rand_string(12);

        let mut lk = Lock::new(ck.clone(), &name);

        lk.acquire().await;

        tokio::time::sleep(Duration::from_millis(1000)).await;
        let leader = ts.find_leader().await.expect("no leader found before kill");
        ts.kill(leader).await;

        lk.release().await;

        lk.acquire().await;
        lk.release().await;

        let ck2 = ts.make_client();
        let mut lk2 = Lock::new(ck2, &name);
        lk2.acquire().await;
        lk2.release().await;
    });
}

#[test]
fn test_lock_with_crash_kvraft() {
    sim::run(|| async {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let ts = TestCluster::new(5).await;
        let done = Arc::new(AtomicBool::new(false));
        let chaos_handle = ts.spawn_chaos(done.clone(), 3);

        let clients = (0..2).map(|_| ts.make_client()).collect();
        run_lock_clients(clients, Duration::from_secs(10)).await;
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        chaos_handle.await.unwrap();
    });
}

/// Unreliable networks complete far fewer operations per second, so those
/// runs are longer and use fewer keys to keep enough contention per key.
fn linearizable(config: NetworkConfig, partitions: bool, crashes: bool) {
    let unreliable = config.request_drop_rate > 0.0;
    let (nkeys, secs) = match (unreliable, partitions && crashes) {
        (true, true) => (5, 60),
        (true, false) => (5, 30),
        (false, _) => (10, 10),
    };
    sim::run(move || {
        common::raft::linearizable_test_kvraft(
            5,
            config.clone(),
            partitions,
            crashes,
            5,
            nkeys,
            std::time::Duration::from_secs(secs),
        )
    });
}

#[test]
fn test_linearizable_kvraft() {
    linearizable(NetworkConfig::reliable(), false, false);
}

#[test]
fn test_linearizable_unreliable_kvraft() {
    linearizable(NetworkConfig::unreliable(), false, false);
}

#[test]
fn test_linearizable_partition_kvraft() {
    linearizable(NetworkConfig::reliable(), true, false);
}

#[test]
fn test_linearizable_crash_kvraft() {
    linearizable(NetworkConfig::reliable(), false, true);
}

#[test]
fn test_linearizable_unreliable_partition_crash_kvraft() {
    linearizable(NetworkConfig::unreliable(), true, true);
}
