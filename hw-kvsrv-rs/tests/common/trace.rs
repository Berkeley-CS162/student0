use std::fmt::{self, Write as _};
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing::subscriber::DefaultGuard;
use tracing::{Event, Metadata, Subscriber};
use tracing_subscriber::fmt::format::{FormatEvent, FormatFields, Writer};
use tracing_subscriber::fmt::{FmtContext, FormattedFields, MakeWriter};
use tracing_subscriber::layer::{Context, Filter, Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{EnvFilter, Registry};

use kvsrv::timeline::{self, Annotation, Color, SpanId};

/// Lines of log printed when a test fails (the full log is in the file).
const TAIL_LINES: usize = 40;

/// turmoil enters a `node{name=...}` span (target `turmoil`) whenever it
/// runs a simulated host. We record the name on that span.
struct NodeName(String);

fn is_node_span(meta: &Metadata<'_>) -> bool {
    meta.is_span() && meta.name() == "node" && meta.target().starts_with("turmoil")
}

/// Row label for a simulated host.
fn tag_for(node: &str) -> String {
    match node.strip_prefix("node-") {
        Some(i) => format!("Server {i}"),
        None if node == "test" => "Clients".to_string(),
        None if node == "kv" => "Server".to_string(),
        None => node.to_string(),
    }
}

fn node_in_scope<'a, S>(
    mut spans: impl Iterator<Item = tracing_subscriber::registry::SpanRef<'a, S>>,
) -> String
where
    S: for<'l> LookupSpan<'l> + 'a,
{
    spans
        .find_map(|s| s.extensions().get::<NodeName>().map(|n| n.0.clone()))
        .unwrap_or_else(|| "test".to_string())
}

/// An env filter that always lets turmoil's `node` span through, so every
/// layer can tell which host produced an event.
struct WithNodes(EnvFilter);

impl<S> Filter<S> for WithNodes
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn enabled(&self, meta: &Metadata<'_>, cx: &Context<'_, S>) -> bool {
        is_node_span(meta) || Filter::<S>::enabled(&self.0, meta, cx)
    }
    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> tracing::subscriber::Interest {
        if is_node_span(meta) {
            tracing::subscriber::Interest::always()
        } else {
            Filter::<S>::callsite_enabled(&self.0, meta)
        }
    }
    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        // The node span is INFO, so never hint below that.
        Filter::<S>::max_level_hint(&self.0)
            .map(|l| l.max(tracing::level_filters::LevelFilter::INFO))
    }
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        Filter::<S>::on_new_span(&self.0, attrs, id, ctx)
    }
    fn on_record(&self, id: &Id, values: &tracing::span::Record<'_>, ctx: Context<'_, S>) {
        Filter::<S>::on_record(&self.0, id, values, ctx)
    }
    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        Filter::<S>::on_enter(&self.0, id, ctx)
    }
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        Filter::<S>::on_exit(&self.0, id, ctx)
    }
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        Filter::<S>::on_close(&self.0, id, ctx)
    }
}

fn env_filter(var: &str, default: &str) -> EnvFilter {
    let spec = std::env::var(var).unwrap_or_else(|_| default.to_string());
    EnvFilter::try_new(&spec).unwrap_or_else(|e| panic!("bad {var}={spec:?}: {e}"))
}

struct SimFormat;

impl<S, N> FormatEvent<S, N> for SimFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut w: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let t = timeline::sim_time().as_secs_f64();
        let node = ctx
            .event_scope()
            .map(|scope| node_in_scope(scope))
            .unwrap_or_else(|| "test".to_string());
        let meta = event.metadata();
        write!(w, "[{t:>9.3}s {node:<8}] {:>5} ", meta.level())?;
        if let Some(scope) = ctx.event_scope() {
            for span in scope.from_root() {
                if span.extensions().get::<NodeName>().is_some() {
                    continue;
                }
                write!(w, "{}", span.name())?;
                if let Some(fields) = span.extensions().get::<FormattedFields<N>>() {
                    if !fields.is_empty() {
                        write!(w, "{{{fields}}}")?;
                    }
                }
                write!(w, ": ")?;
            }
        }
        ctx.field_format().format_fields(w.by_ref(), event)?;
        writeln!(w)
    }
}

/// In-memory log buffer (optionally echoed to stderr).
#[derive(Clone, Default)]
struct LogBuffer {
    buf: Arc<Mutex<Vec<u8>>>,
    echo: bool,
}

impl std::io::Write for LogBuffer {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if self.echo {
            eprint!("{}", String::from_utf8_lossy(data));
        }
        self.buf.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogBuffer {
    type Writer = LogBuffer;
    fn make_writer(&'a self) -> LogBuffer {
        self.clone()
    }
}

/// Formats fields as `message k=v k=v` (message first, without a key).
#[derive(Default)]
struct FieldText {
    message: String,
    rest: String,
}

impl FieldText {
    fn text(self) -> String {
        match (self.message.is_empty(), self.rest.is_empty()) {
            (_, true) => self.message,
            (true, false) => self.rest,
            (false, false) => format!("{} {}", self.message, self.rest),
        }
    }
}

impl Visit for FieldText {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            if !self.rest.is_empty() {
                self.rest.push(' ');
            }
            let _ = write!(self.rest, "{}={value:?}", field.name());
        }
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            if !self.rest.is_empty() {
                self.rest.push(' ');
            }
            let _ = write!(self.rest, "{}={value}", field.name());
        }
    }
}

struct NameVisitor(Option<String>);

impl Visit for NameVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "name" {
            self.0 = Some(format!("{value:?}").trim_matches('"').to_string());
        }
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "name" {
            self.0 = Some(value.to_string());
        }
    }
}

/// Records turmoil node names, and turns the implementation's events and
/// spans into timeline points and bars.
struct TimelineLayer;

impl<S> Layer<S> for TimelineLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        if is_node_span(attrs.metadata()) {
            let mut v = NameVisitor(None);
            attrs.record(&mut v);
            span.extensions_mut()
                .insert(NodeName(v.0.unwrap_or_else(|| "?".into())));
            return;
        }
        let node = node_in_scope(span.scope().skip(1));
        let mut fields = FieldText::default();
        attrs.record(&mut fields);
        let fields = fields.text();
        let description = if fields.is_empty() {
            span.name().to_string()
        } else {
            format!("{} {fields}", span.name())
        };
        let id = timeline::begin(
            tag_for(&node),
            description,
            format!("span {}::{}", attrs.metadata().target(), span.name()),
            Color::Default,
        );
        span.extensions_mut().insert(id);
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(&id) {
            if let Some(tid) = span.extensions().get::<SpanId>() {
                timeline::end(*tid);
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let node = ctx
            .event_scope(event)
            .map(|scope| node_in_scope(scope))
            .unwrap_or_else(|| "test".to_string());
        let mut fields = FieldText::default();
        event.record(&mut fields);
        let meta = event.metadata();
        timeline::push(
            tag_for(&node),
            fields.text(),
            format!("{} {}", meta.level(), meta.target()),
            Color::Default,
        );
    }
}

/// Installed for the duration of one simulation run.
pub struct Capture {
    logs: LogBuffer,
    _guard: DefaultGuard,
}

/// Install the subscriber for the current thread.
pub fn install() -> Capture {
    let logs = LogBuffer {
        buf: Arc::default(),
        echo: std::env::var("KVSRV_LOG_ECHO").is_ok_and(|v| !v.is_empty() && v != "0"),
    };
    let fmt = tracing_subscriber::fmt::layer()
        .event_format(SimFormat)
        .with_ansi(false)
        .with_writer(logs.clone())
        .with_filter(WithNodes(env_filter("KVSRV_LOG", "kvsrv=info")));
    let timeline = TimelineLayer.with_filter(WithNodes(env_filter("KVSRV_TIMELINE", "kvsrv=info")));
    let subscriber = Registry::default().with(fmt).with(timeline);
    Capture {
        logs,
        _guard: tracing::subscriber::set_default(subscriber),
    }
}

fn artifact_path(kind: &str, label: &str, ext: &str) -> Option<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(kind);
    std::fs::create_dir_all(&dir).ok()?;
    Some(dir.join(format!("{label}.{ext}")))
}

impl Capture {
    /// Write the full log to a file and print its tail. Returns the path.
    pub fn dump(&self, label: &str) -> Option<PathBuf> {
        let buf = self.logs.buf.lock().unwrap().clone();
        if buf.is_empty() {
            return None;
        }
        let text = String::from_utf8_lossy(&buf);
        let lines: Vec<&str> = text.lines().collect();
        let skip = lines.len().saturating_sub(TAIL_LINES);
        eprintln!(
            "\n--- last {} of {} log lines ---",
            lines.len() - skip,
            lines.len()
        );
        for line in &lines[skip..] {
            eprintln!("{line}");
        }
        let path = artifact_path("logs", label, "log")?;
        std::fs::write(&path, &buf).ok()?;
        Some(path)
    }
}
