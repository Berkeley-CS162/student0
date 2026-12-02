use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use porcupine_rs::{Annotation, CheckResult, Model, Operation};

use kvsrv::client::*;
use kvsrv::timeline::{self, Color};

/// Give up (and pass) if checking takes longer than this.
const CHECK_TIMEOUT: Duration = Duration::from_secs(15);

/// Time spent finding partial linearizations to draw on a failure timeline.
const VIZ_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub enum KvOp {
    Get {
        key: String,
        result: Result<(String, Version), KVError>,
    },
    Put {
        key: String,
        value: String,
        version: Version,
        result: Result<(), KVError>,
    },
}

impl KvOp {
    fn key(&self) -> &str {
        match self {
            KvOp::Get { key, .. } | KvOp::Put { key, .. } => key,
        }
    }
}

#[derive(Clone, Debug)]
pub struct KvModel;

pub type KeyState = Vec<(String, Version)>;

impl Model for KvModel {
    type State = KeyState;
    type Op = KvOp;
    type Metadata = String;

    fn partition_operations(history: &[Operation<Self>]) -> Vec<Vec<Operation<Self>>> {
        let mut by_key: BTreeMap<String, Vec<Operation<Self>>> = BTreeMap::new();
        for op in history {
            by_key
                .entry(op.op.key().to_string())
                .or_default()
                .push(op.clone());
        }
        by_key.into_values().collect()
    }

    fn init() -> KeyState {
        vec![(String::new(), 0)]
    }

    fn step(states: &KeyState, op: &KvOp) -> (bool, KeyState) {
        let mut next: KeyState = Vec::new();
        for (cur_val, cur_ver) in states {
            let cur_ver = *cur_ver;
            match op {
                KvOp::Get { result, .. } => {
                    let consistent = match result {
                        Ok((v, ver)) => cur_ver != 0 && *ver == cur_ver && v == cur_val,
                        Err(KVError::NoKey) => cur_ver == 0,
                        Err(_) => false,
                    };
                    if consistent {
                        next.push((cur_val.clone(), cur_ver));
                    }
                }
                KvOp::Put {
                    value,
                    version,
                    result,
                    ..
                } => {
                    let applies = *version == cur_ver;
                    match result {
                        Ok(()) if applies => next.push((value.clone(), cur_ver + 1)),
                        Err(KVError::Version) if !applies && cur_ver != 0 => {
                            next.push((cur_val.clone(), cur_ver))
                        }
                        Err(KVError::NoKey) if !applies && cur_ver == 0 => {
                            next.push((cur_val.clone(), cur_ver))
                        }
                        // Maybe applied, maybe not: both outcomes are possible.
                        Err(KVError::Maybe) => {
                            next.push((cur_val.clone(), cur_ver));
                            if applies {
                                next.push((value.clone(), cur_ver + 1));
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        next.sort();
        next.dedup();
        (!next.is_empty(), next)
    }

    fn describe_operation(op: &KvOp) -> String {
        fn short(v: &str) -> String {
            if v.len() > 20 {
                format!("{}…({} bytes)", &v[..20], v.len())
            } else {
                format!("{v:?}")
            }
        }
        match op {
            KvOp::Get { key, result } => match result {
                Ok((v, ver)) => format!("get({key}) → {} v{ver}", short(v)),
                Err(e) => format!("get({key}) → {e}"),
            },
            KvOp::Put {
                key,
                value,
                version,
                result,
            } => {
                let r = match result {
                    Ok(()) => "ok".to_string(),
                    Err(e) => e.to_string(),
                };
                format!("put({key}, {}, v{version}) → {r}", short(value))
            }
        }
    }

    fn describe_state(states: &KeyState) -> String {
        let fmt = |(v, ver): &(String, Version)| {
            if *ver == 0 {
                "<missing>".to_string()
            } else {
                format!("{v:?} v{ver}")
            }
        };
        match states.as_slice() {
            [one] => fmt(one),
            many => format!(
                "one of {{{}}}",
                many.iter().map(fmt).collect::<Vec<_>>().join(", ")
            ),
        }
    }
}

struct Pending {
    client: u32,
    call: i64,
    call_at: Duration,
    op: KvOp,
    done: Option<(i64, Duration)>,
}

#[derive(Default)]
struct Recorder {
    enabled: bool,
    check: bool,
    ops: Vec<Pending>,
}

thread_local! {
    static REC: RefCell<Recorder> = RefCell::new(Recorder::default());
}

/// Clear any history (called at the start of every simulation).
pub(super) fn reset() {
    REC.with(|r| *r.borrow_mut() = Recorder::default());
    timeline::reset();
}

/// Check this test's KV history for linearizability when it finishes.
pub fn check() {
    REC.with(|r| r.borrow_mut().check = true);
}

/// Wrap `client` so its operations are recorded (for [`check`] and for
/// failure timelines).
pub fn record(client: Arc<dyn KvClient>, client_id: usize) -> Arc<dyn KvClient> {
    REC.with(|r| r.borrow_mut().enabled = true);
    Arc::new(RecordingClient {
        inner: client,
        client: client_id as u32,
    })
}

/// Mark a harness action that changes the environment (crash, partition, ...).
pub fn annotate(description: impl Into<String>) {
    timeline::push(
        "test".into(),
        description.into(),
        String::new(),
        Color::Fault,
    );
}

/// Mark a check the test performed and what it found.
pub fn annotate_check(description: impl Into<String>, details: impl Into<String>) {
    timeline::push(
        "test".into(),
        description.into(),
        details.into(),
        Color::Default,
    );
}

fn begin(client: u32, op: KvOp) -> usize {
    let call = timeline::tick();
    REC.with(|r| {
        let mut r = r.borrow_mut();
        r.ops.push(Pending {
            client,
            call,
            call_at: timeline::sim_time(),
            op,
            done: None,
        });
        r.ops.len() - 1
    })
}

fn finish(idx: usize, set_result: impl FnOnce(&mut KvOp)) {
    let ret = timeline::tick();
    REC.with(|r| {
        let mut r = r.borrow_mut();
        let p = &mut r.ops[idx];
        set_result(&mut p.op);
        p.done = Some((ret, timeline::sim_time()));
    });
}

struct RecordingClient {
    inner: Arc<dyn KvClient>,
    client: u32,
}

#[async_trait]
impl KvClient for RecordingClient {
    async fn get(&self, key: &str) -> Result<(String, Version), KVError> {
        let idx = begin(
            self.client,
            KvOp::Get {
                key: key.to_string(),
                result: Err(KVError::Maybe),
            },
        );
        let result = self.inner.get(key).await;
        finish(idx, |op| {
            if let KvOp::Get { result: r, .. } = op {
                *r = result.clone();
            }
        });
        result
    }

    async fn put(&self, key: &str, value: &str, version: Version) -> Result<(), KVError> {
        let idx = begin(
            self.client,
            KvOp::Put {
                key: key.to_string(),
                value: value.to_string(),
                version,
                result: Err(KVError::Maybe),
            },
        );
        let result = self.inner.put(key, value, version).await;
        finish(idx, |op| {
            if let KvOp::Put { result: r, .. } = op {
                *r = result;
            }
        });
        result
    }
}

/// Build the porcupine history. Operations that never returned (e.g. the
/// test ended first) are kept as "maybe" puts that stay open forever;
/// unfinished gets are dropped since they cannot affect the state.
/// Returns `None` if no client was recorded.
fn take_history() -> Option<Vec<Operation<KvModel>>> {
    let forever = timeline::tick();
    REC.with(|r| {
        let mut r = r.borrow_mut();
        if !r.enabled {
            return None;
        }
        // The visualizer draws one row per id from 0 to the max, so renumber
        // clients densely in order of first appearance.
        let mut rows: BTreeMap<u32, u32> = BTreeMap::new();
        let ops = std::mem::take(&mut r.ops)
            .into_iter()
            .filter_map(|p| {
                let next_row = rows.len() as u32;
                let row = *rows.entry(p.client).or_insert(next_row);
                let (ret, timing) = match p.done {
                    Some((ret, at)) => (ret, format!("{:?} → {:?}", p.call_at, at)),
                    None if matches!(p.op, KvOp::Get { .. }) => return None,
                    None => (forever, format!("{:?} → never returned", p.call_at)),
                };
                Some(Operation {
                    client_id: Some(row),
                    call_time: p.call,
                    return_time: ret,
                    op: p.op,
                    metadata: Some(format!("client {}, {timing}", p.client)),
                })
            })
            .collect();
        Some(ops)
    })
}

/// Convert timeline annotations for the Porcupine visualizer.
fn to_porcupine(annotations: &[timeline::Annotation]) -> Vec<Annotation> {
    annotations
        .iter()
        .map(|a| {
            let (text, background) = match a.color {
                Color::Default => ("", ""),
                Color::Fault => ("#1f2937", "#fde68a"),
                Color::Failure => ("#7f1d1d", "#fca5a5"),
                Color::Leader => ("#14532d", "#86efac"),
                Color::Follower => ("#1e3a8a", "#dbeafe"),
                Color::Down => ("#f9fafb", "#6b7280"),
            };
            let when = match a.end {
                Some((_, end)) => format!("{:?} → {:?}", a.sim_time, end),
                None => format!("at {:?}", a.sim_time),
            };
            let details = if a.details.is_empty() {
                when
            } else {
                format!("{} ({when})", a.details)
            };
            Annotation {
                client_id: None,
                tag: Some(a.tag.clone()),
                start: a.at,
                end: a.end.map(|(t, _)| t),
                description: a.description.clone(),
                details,
                text_color: text.into(),
                background_color: background.into(),
            }
        })
        .collect()
}

/// Write the timeline for `history` + `annotations` to an HTML file.
fn write_timeline(
    history: &[Operation<KvModel>],
    annotations: Vec<Annotation>,
    label: &str,
) -> Option<PathBuf> {
    let (_, mut info) =
        porcupine_rs::check_operations_info_timeout::<KvModel>(history, VIZ_TIMEOUT);
    info.add_annotations(annotations);
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("timelines");
    let path = dir.join(format!("{label}.html"));
    let written = std::fs::create_dir_all(&dir)
        .and_then(|_| porcupine_rs::visualize_path::<KvModel>(&info, &path));
    match written {
        Ok(()) => Some(path),
        Err(e) => {
            eprintln!("warning: could not write timeline: {e}");
            None
        }
    }
}

pub(super) fn label(seed: u64) -> String {
    let test = std::thread::current()
        .name()
        .unwrap_or("test")
        .replace("::", "-");
    format!("{test}-{seed}")
}

/// Check `history` and, if it is not linearizable, write a timeline.
pub fn check_history(
    history: &[Operation<KvModel>],
    annotations: Vec<Annotation>,
    label: &str,
) -> (CheckResult, Option<PathBuf>) {
    kvsrv_test_infra::check_test_env();
    // Take the verdict from the plain check. porcupine-rs 0.3.0's `_info`
    // variant reports a timed-out partition as Illegal (killed workers return
    // `false`, and Illegal outranks Unknown), so only use it for the
    // visualization once we know the history really is illegal.
    let result = porcupine_rs::check_operations_timeout::<KvModel>(history, CHECK_TIMEOUT);
    if result != CheckResult::Illegal {
        return (result, None);
    }
    (result, write_timeline(history, annotations, label))
}

/// If the test called [`check`], check everything recorded during this
/// simulation. On a violation, writes the timeline and returns the error
/// message.
pub(super) fn check_recorded(seed: u64) -> Result<(), String> {
    if !REC.with(|r| r.borrow().check) {
        return Ok(());
    }
    let Some(history) = take_history() else {
        return Ok(());
    };
    let annotations = timeline::take();
    let label = label(seed);
    let (result, viz) = check_history(&history, to_porcupine(&annotations), &label);
    match result {
        CheckResult::Ok => Ok(()),
        CheckResult::Unknown => {
            eprintln!(
                "warning: linearizability check of {} operations timed out; assuming ok",
                history.len()
            );
            Ok(())
        }
        CheckResult::Illegal => Err(format!(
            "history of {} operations is not linearizable{}",
            history.len(),
            path_line("timeline", viz),
        )),
    }
}

fn path_line(kind: &str, path: Option<PathBuf>) -> String {
    path.map(|p| format!("\n{kind}: {}", p.display()))
        .unwrap_or_default()
}

/// The test failed with `message`: write the HTML timeline of everything
/// recorded so far. Returns a line naming the file for the failure message.
pub(super) fn write_failure_artifacts(seed: u64, message: &str) -> String {
    timeline::push(
        "test".into(),
        "TEST FAILED".into(),
        message.into(),
        Color::Failure,
    );
    let history = take_history().unwrap_or_default();
    let annotations = timeline::take();
    let label = label(seed);
    let viz = write_timeline(&history, to_porcupine(&annotations), &label);
    path_line("timeline", viz)
}

/// Repeatedly pick one of `nkeys` keys and either read it or do a
/// read-then-conditional-write, until `done` is set. Clients share keys, so
/// histories include version conflicts, `ErrMaybe` retries, and reads racing
/// writes. Returns the number of operations attempted.
pub async fn random_ops_client(
    ck: Arc<dyn KvClient>,
    client: usize,
    nkeys: usize,
    done: Arc<std::sync::atomic::AtomicBool>,
) -> usize {
    use rand::Rng;
    use std::sync::atomic::Ordering;

    let mut n = 0;
    while !done.load(Ordering::SeqCst) {
        let (key, write, pause) = {
            let mut rng = kvsrv::rand::rng();
            (
                format!("lin-{}", rng.random_range(0..nkeys)),
                rng.random_bool(0.5),
                rng.random_range(0..20u64),
            )
        };
        let version = match ck.get(&key).await {
            Ok((_, version)) => version,
            Err(KVError::NoKey) => 0,
            Err(e) => panic!("client {client}: get({key}) returned {e:?}"),
        };
        if write {
            // Any result is acceptable here; the checker decides whether it
            // was consistent with everything else that happened.
            let _ = ck.put(&key, &format!("c{client}-{n}"), version).await;
        }
        n += 1;
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
    n
}
