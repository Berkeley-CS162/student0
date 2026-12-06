use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use kvsrv_lib::rpc::faults;
use tokio::sync::oneshot;

/// Upper bound on simulated time for a single test.
const SIM_LIMIT: Duration = Duration::from_secs(30 * 60);

pub type HostFuture = Pin<Box<dyn Future<Output = turmoil::Result>>>;
pub type HostFactory = Box<dyn Fn() -> HostFuture>;

enum Ctl {
    Host(String, HostFactory),
    Crash(String),
    Bounce(String),
}

thread_local! {
    static QUEUE: RefCell<Vec<(Ctl, oneshot::Sender<()>)>> = const { RefCell::new(Vec::new()) };
}

/// Queue `ctl` for the step loop; the receiver fires once it has been applied.
/// (Synchronous so callers' futures never hold a `Ctl` across an await.)
fn enqueue(ctl: Ctl) -> oneshot::Receiver<()> {
    let (tx, rx) = oneshot::channel();
    QUEUE.with(|q| q.borrow_mut().push((ctl, tx)));
    rx
}

pub async fn add_host(name: &str, factory: HostFactory) {
    let applied = enqueue(Ctl::Host(name.to_string(), factory));
    applied.await.expect("simulation stopped");
    wait_listening(name).await;
}

async fn wait_listening(name: &str) {
    for _ in 0..10_000 {
        if turmoil::net::TcpStream::connect((name, kvsrv_lib::rpc::PORT))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!(
        "host {name} never started listening on port {}",
        kvsrv_lib::rpc::PORT
    );
}

/// Kill everything running on host `name`.
pub async fn crash(name: &str) {
    let applied = enqueue(Ctl::Crash(name.to_string()));
    applied.await.expect("simulation stopped");
}

/// Restart host `name` with fresh software (state survives only via Persister).
pub async fn bounce(name: &str) {
    let applied = enqueue(Ctl::Bounce(name.to_string()));
    applied.await.expect("simulation stopped");
}

/// Parse a seed list such as `"42,61,100..110"`.
fn parse_seeds(spec: &str) -> Vec<u64> {
    let mut seeds = Vec::new();
    for part in spec.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        match part.split_once("..") {
            Some((a, b)) => {
                let a: u64 = a.trim().parse().expect("KVSRV_SEEDS: bad range start");
                let b: u64 = b.trim().parse().expect("KVSRV_SEEDS: bad range end");
                seeds.extend(a..b);
            }
            None => seeds.push(part.parse().expect("KVSRV_SEEDS: bad seed")),
        }
    }
    assert!(!seeds.is_empty(), "KVSRV_SEEDS is empty");
    seeds
}

/// The seeds to run this test with (see the module docs).
fn seeds() -> Vec<u64> {
    if let Ok(spec) = std::env::var("KVSRV_SEEDS") {
        return parse_seeds(&spec);
    }
    match std::env::var("KVSRV_SEED") {
        Ok(s) => vec![s.trim().parse().expect("KVSRV_SEED must be a u64")],
        Err(_) => vec![rand::random()],
    }
}

/// Prints the seed if the test fails, so it can be replayed.
struct SeedReport(u64);

impl Drop for SeedReport {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "\n*** test failed with seed {0}; replay with KVSRV_SEED={0} ***\n",
                self.0
            );
        }
    }
}

/// Run a test inside a fresh simulation, once per configured seed.
/// `test` builds the test body; it is called again for every seed.
pub fn run<F, Fut>(test: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = ()> + 'static,
{
    kvsrv_test_infra::initialize();
    let seeds = seeds();
    for (i, &seed) in seeds.iter().enumerate() {
        if seeds.len() > 1 {
            eprintln!("  seed {seed} ({}/{})", i + 1, seeds.len());
        }
        run_seed(seed, test());
    }
}

fn run_seed(seed: u64, test: impl Future<Output = ()> + 'static) {
    let _report = SeedReport(seed);
    // Before the simulation is built, so it is dropped after it.
    let capture = super::trace::install();
    kvsrv_lib::rand::seed(seed);
    faults::reset();
    super::reset_client_ids();
    super::linearizability::reset();
    QUEUE.with(|q| q.borrow_mut().clear());

    let mut sim = turmoil::Builder::new()
        .simulation_duration(SIM_LIMIT)
        .tick_duration(Duration::from_millis(1))
        .min_message_latency(Duration::ZERO)
        .max_message_latency(Duration::from_millis(1))
        .rng_seed(seed)
        .build();

    sim.client("test", async move {
        test.await;
        Ok(())
    });

    loop {
        let done = match sim.step() {
            Ok(done) => done,
            Err(e) => {
                let files = super::linearizability::write_failure_artifacts(seed, &e.to_string());
                let log = log_line(&capture, seed);
                panic!("simulation failed: {e}{files}{log}");
            }
        };
        let pending = QUEUE.with(|q| std::mem::take(&mut *q.borrow_mut()));
        for (ctl, ack) in pending {
            match ctl {
                Ctl::Host(name, factory) => sim.host(name.as_str(), move || factory()),
                Ctl::Crash(name) => sim.crash(name.as_str()),
                Ctl::Bounce(name) => sim.bounce(name.as_str()),
            }
            let _ = ack.send(());
        }
        if done {
            break;
        }
    }

    if let Err(msg) = super::linearizability::check_recorded(seed) {
        let log = log_line(&capture, seed);
        panic!("{msg}{log}");
    }
}

/// Write the test's log (printing its tail) and name the file.
fn log_line(capture: &super::trace::Capture, seed: u64) -> String {
    capture
        .dump(&super::linearizability::label(seed))
        .map(|p| format!("\nlog: {}", p.display()))
        .unwrap_or_default()
}
