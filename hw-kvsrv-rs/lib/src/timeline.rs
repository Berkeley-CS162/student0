//! Mark events on the timeline the tests draw when they fail.
//!
//! When a test fails, the harness writes an HTML timeline of the run: client
//! operations, crashes, restarts, partitions, the checks the test performed,
//! and anything you annotate here. Use one tag per server so each server gets
//! its own row:
//!
//! ```ignore
//! kvsrv_lib::timeline::annotate(
//!     format!("Server {}", self.me),
//!     "became leader",
//!     format!("term {term}, log length {}", log.len()),
//! );
//! ```
//!
//! Annotations are cheap, and they only show up when a test fails, so feel
//! free to annotate elections, term changes, log truncations, and so on.
//!
//! You usually don't need to call this directly: `tracing` events at `info`
//! level and above (e.g. `tracing::info!(term, "became leader")`) and spans
//! (e.g. `#[tracing::instrument]`) from your code are added to the timeline
//! automatically, on the row of the server that produced them.

use std::cell::RefCell;
use std::time::Duration;

/// Mark an event on the failure timeline.
///
/// - `tag`: the row to draw it in, e.g. `"Server 2"`.
/// - `description`: short text shown on the timeline.
/// - `details`: longer text shown when hovering.
pub fn annotate(
    tag: impl Into<String>,
    description: impl Into<String>,
    details: impl Into<String>,
) {
    push(
        tag.into(),
        description.into(),
        details.into(),
        Color::Default,
    );
}

/// An annotation, as recorded: a point event, or an interval if `end` is set.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct Annotation {
    pub tag: String,
    pub description: String,
    pub details: String,
    /// Logical timestamp; orders all timeline events exactly.
    pub at: i64,
    /// Simulated time of the event.
    pub sim_time: Duration,
    /// For intervals: logical and simulated end time.
    pub end: Option<(i64, Duration)>,
    pub color: Color,
}

#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Color {
    Default,
    /// Harness actions that change the environment (crash, partition, ...).
    Fault,
    /// Test failures.
    Failure,
    /// A server leading (role rows).
    Leader,
    /// A server crashed (role rows).
    Down,
    /// A server alive but not leading (role rows).
    Follower,
}

#[derive(Default)]
struct Timeline {
    clock: i64,
    annotations: Vec<Annotation>,
    next_span: u64,
    open: std::collections::BTreeMap<u64, Annotation>,
}

/// Handle to an interval started with [`begin`].
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SpanId(u64);

thread_local! {
    // The simulation is single-threaded, so the order in which events are
    // recorded here is their exact real-time order.
    static TIMELINE: RefCell<Timeline> = RefCell::new(Timeline::default());
}

/// Current simulated time (zero outside a simulation).
#[doc(hidden)]
pub fn sim_time() -> Duration {
    turmoil::sim_elapsed().unwrap_or_default()
}

/// Advance and return the logical clock shared by every timeline event.
#[doc(hidden)]
pub fn tick() -> i64 {
    TIMELINE.with(|t| {
        let mut t = t.borrow_mut();
        t.clock += 1;
        t.clock
    })
}

#[doc(hidden)]
pub fn push(tag: String, description: String, details: String, color: Color) {
    let at = tick();
    let sim_time = sim_time();
    TIMELINE.with(|t| {
        t.borrow_mut().annotations.push(Annotation {
            tag,
            description,
            details,
            at,
            sim_time,
            end: None,
            color,
        })
    });
}

/// Start an interval; it is closed by [`end`] (or when the timeline is taken).
#[doc(hidden)]
pub fn begin(tag: String, description: String, details: String, color: Color) -> SpanId {
    let at = tick();
    let sim_time = sim_time();
    TIMELINE.with(|t| {
        let mut t = t.borrow_mut();
        t.next_span += 1;
        let id = t.next_span;
        t.open.insert(
            id,
            Annotation {
                tag,
                description,
                details,
                at,
                sim_time,
                end: None,
                color,
            },
        );
        SpanId(id)
    })
}

/// Close an interval started with [`begin`]. Unknown ids are ignored.
#[doc(hidden)]
pub fn end(id: SpanId) {
    let at = tick();
    let now = sim_time();
    TIMELINE.with(|t| {
        let mut t = t.borrow_mut();
        if let Some(mut a) = t.open.remove(&id.0) {
            a.end = Some((at, now));
            t.annotations.push(a);
        }
    });
}

/// Remove and return all annotations recorded so far, closing any intervals
/// that are still open at the current time.
#[doc(hidden)]
pub fn take() -> Vec<Annotation> {
    let at = tick();
    let now = sim_time();
    TIMELINE.with(|t| {
        let mut t = t.borrow_mut();
        let open = std::mem::take(&mut t.open);
        for (_, mut a) in open {
            a.end = Some((at, now));
            t.annotations.push(a);
        }
        let mut all = std::mem::take(&mut t.annotations);
        all.sort_by_key(|a| a.at);
        all
    })
}

/// Forget everything (called at the start of every simulation).
#[doc(hidden)]
pub fn reset() {
    TIMELINE.with(|t| *t.borrow_mut() = Timeline::default());
}
