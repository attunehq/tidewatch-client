//! Tidewatch's telemetry client for Rust: what an app says through `tracing` and `metrics`
//! becomes logs, spans, and metrics in Tidewatch.
//!
//! This one file is the whole client. An app depends on it as the crate `tidewatch-client`,
//! from the repository `attunehq/tidewatch-client`. (Its README, beside it, says more.)
//!
//! As the process starts:
//!
//! ```ignore
//! let tidewatch = tidewatch_client::connect(tidewatch_client::Options::from_env("server"));
//! tracing_subscriber::registry().with(tidewatch.layer()).init();
//! metrics::set_global_recorder(tidewatch.recorder())?;
//! ```
//!
//! Two promises it keeps, because monitoring must never be why an app is down:
//!
//! - **Nothing here panics, and nothing here returns an error** because of Tidewatch. A send
//!   that fails (Tidewatch is down, the network is, the token is wrong) tells `on_error` and
//!   is otherwise forgotten.
//! - **Nothing here holds the app up.** An event, a span, or a count costs the app a little
//!   memory and a lock held for a moment. Everything slower (encoding, the token, the network)
//!   happens on a thread that belongs to the client. Only [`Tidewatch::flush`] and
//!   [`Tidewatch::shutdown`] wait on Tidewatch, and only for the app that awaits them.
//!
//! What is waiting to be sent is bounded: when Tidewatch cannot be reached, the newest records
//! are dropped and counted, and the count is told to `on_error`.
//!
//! With no address to call (`TIDEWATCH_URL` unset, as on a laptop) all of it does nothing.
//!
//! What it sends is OpenTelemetry's OTLP over HTTP, as JSON, to `/v1/logs`, `/v1/traces`, and
//! `/v1/metrics`. Tidewatch takes the project and environment from the token, and the name of
//! the service from what is sent.

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::sync::{Notify, mpsc, oneshot};
use tracing::field::Field;
use tracing::{Level, Subscriber, span};
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::{LookupSpan, Registry, SpanRef};

/// Where Kubernetes keeps a pod's token for Tidewatch, once the pod asks for one.
const DEFAULT_TOKEN_FILE: &str = "/var/run/secrets/tidewatch/token";

/// What the records say made them.
const SCOPE: &str = "tidewatch.rs";

/// How many logs, or spans, one request carries at most. A buffer that reaches this many is
/// sent without waiting for its time.
const BATCH: usize = 500;

/// How finely a histogram divides its values: `2^SCALE` buckets between each power of two and
/// the next. At 3, a bucket's upper edge is about 9% above its lower one.
const SCALE: i32 = 3;

/// How many buckets lie between each power of two and the next.
const BUCKETS_PER_DOUBLING: i32 = 1 << SCALE;

/// What Tidewatch is told when a send fails. See [`Options::on_error`].
type OnError = Arc<dyn Fn(&Error) + Send + Sync>;

/// How to reach Tidewatch, and what to send it.
///
/// [`Options::from_env`] is what an app wants: it reads what the deployment set. Every setter
/// takes the options and gives them back, to be chained.
pub struct Options {
    service: String,
    url: Option<String>,
    token: Token,
    version: Option<String>,
    instance: Option<String>,
    min_level: Level,
    flush_every: Duration,
    metrics_every: Duration,
    buffer: usize,
    max_series: usize,
    timeout: Duration,
    on_error: OnError,
}

impl Options {
    /// Options that read nothing from the environment: no address, so [`connect`] does nothing
    /// until [`Options::url`] gives one. `service` is what this process is called among its
    /// project's: `server`, `worker`.
    pub fn new(service: impl Into<String>) -> Self {
        Self {
            service: service.into(),
            url: None,
            token: Token::File(PathBuf::from(DEFAULT_TOKEN_FILE)),
            version: None,
            instance: None,
            min_level: Level::INFO,
            flush_every: Duration::from_secs(5),
            metrics_every: Duration::from_secs(60),
            buffer: 5_000,
            max_series: 2_000,
            timeout: Duration::from_secs(5),
            on_error: Arc::new(|error| eprintln!("{error}")),
        }
    }

    /// Options from what the deployment set: the address in `TIDEWATCH_URL`, and, to prove who
    /// this process is, the API key in `TIDEWATCH_API_KEY`, or else the token Kubernetes keeps
    /// in the file `TIDEWATCH_TOKEN_FILE` names (`/var/run/secrets/tidewatch/token` unless
    /// set). `service` is what this process is called among its project's: `server`, `worker`.
    pub fn from_env(service: impl Into<String>) -> Self {
        let mut options = Self::new(service);
        options.url = env("TIDEWATCH_URL");
        options.token = match env("TIDEWATCH_API_KEY") {
            Some(key) => Token::Key(key),
            None => Token::File(
                env("TIDEWATCH_TOKEN_FILE")
                    .map_or_else(|| PathBuf::from(DEFAULT_TOKEN_FILE), PathBuf::from),
            ),
        };
        options
    }

    /// Where Tidewatch is. With none, or an empty one, everything does nothing.
    #[must_use]
    pub fn url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    /// Proves who this process is with an API key (`tw_...`).
    #[must_use]
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.token = Token::Key(key.into());
        self
    }

    /// Proves who this process is with the token in this file. It is read again for each
    /// request, because Kubernetes replaces it about every hour.
    #[must_use]
    pub fn token_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.token = Token::File(path.into());
        self
    }

    /// The version of the app that is running, sent as `service.version`. A commit is a good one.
    #[must_use]
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    /// Which copy of the service this process is, sent as `service.instance.id`. Unless given,
    /// it is the hostname (`HOSTNAME`, or else `/etc/hostname`), which in Kubernetes is the
    /// pod's name; and where there is neither, a random id made as the process starts.
    #[must_use]
    pub fn instance(mut self, instance: impl Into<String>) -> Self {
        self.instance = Some(instance.into());
        self
    }

    /// The least severe level sent. `INFO` unless given: events and spans at `DEBUG` and
    /// `TRACE` are not sent. This is the client's own floor: it does not change what any other
    /// layer sees.
    #[must_use]
    pub fn min_level(mut self, level: Level) -> Self {
        self.min_level = level;
        self
    }

    /// How often logs and spans are sent. 5 seconds unless given. Held between a millisecond
    /// and an hour.
    #[must_use]
    pub fn flush_every(mut self, every: Duration) -> Self {
        self.flush_every = every;
        self
    }

    /// How often metrics are sent. A minute unless given. Held between a millisecond and an
    /// hour.
    #[must_use]
    pub fn metrics_every(mut self, every: Duration) -> Self {
        self.metrics_every = every;
        self
    }

    /// How many logs, and how many spans, may wait to be sent. 5,000 of each unless given.
    /// When that many are waiting, new ones are dropped and counted.
    #[must_use]
    pub fn buffer(mut self, records: usize) -> Self {
        self.buffer = records;
        self
    }

    /// How many metric series (a name with one set of labels) are kept. 2,000 unless given.
    /// Past that, new series are refused and counted, so that a label with no end of values
    /// (a user's id, a URL) cannot grow without end either.
    #[must_use]
    pub fn max_series(mut self, series: usize) -> Self {
        self.max_series = series;
        self
    }

    /// How long one request may take. 5 seconds unless given.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// What is told whenever something could not be sent or kept. Unless given, it writes one
    /// line to stderr.
    ///
    /// While Tidewatch cannot be reached, or says to try later, what was to be sent is kept and
    /// sent again, and this is told once, when it starts: not again for every send until
    /// Tidewatch is back. Everything else is told every time, because each time is something
    /// lost: a refusal, records Tidewatch rejected, records dropped because too many were
    /// waiting.
    ///
    /// It is called on the client's own thread, where the client records nothing: so it may
    /// log through `tracing`, and what it logs reaches the app's other layers but is not sent
    /// back to Tidewatch.
    #[must_use]
    pub fn on_error(mut self, on_error: impl Fn(&Error) + Send + Sync + 'static) -> Self {
        self.on_error = Arc::new(on_error);
        self
    }
}

/// How this process proves who it is.
enum Token {
    /// An API key, sent as it is.
    Key(String),
    /// A file holding the token, read again for each request.
    File(PathBuf),
}

impl Token {
    /// The token to send now, or why there is none.
    fn read(&self) -> Result<String, String> {
        match self {
            Token::Key(key) => Ok(key.clone()),
            Token::File(path) => match std::fs::read_to_string(path) {
                Ok(token) if token.trim().is_empty() => {
                    Err(format!("the token in {} is empty", path.display()))
                }
                Ok(token) => Ok(token.trim().to_owned()),
                Err(error) => Err(format!(
                    "could not read the token in {}: {error}",
                    path.display()
                )),
            },
        }
    }
}

/// Something that could not be sent to Tidewatch, or kept for it. Given to `on_error`, never
/// returned.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Error {
    /// What was being done: `send logs`, `keep 12 spans`.
    pub doing: String,
    /// Why it could not be.
    pub message: String,
    /// The status Tidewatch answered with, if it answered.
    pub status: Option<u16>,
    /// Tidewatch's word for the refusal, such as `unauthorized`, if it gave one.
    pub code: Option<String>,
}

impl Error {
    fn new(doing: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            doing: doing.into(),
            message: message.into(),
            status: None,
            code: None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tidewatch: could not {}: {}", self.doing, self.message)
    }
}

impl std::error::Error for Error {}

/// Starts sending to Tidewatch, on a thread of the client's own. Call it once, as the process
/// starts, and install what it gives back: [`Tidewatch::layer`] and [`Tidewatch::recorder`].
///
/// With no address in the options it starts nothing, and what it gives back does nothing.
pub fn connect(options: Options) -> Tidewatch {
    let nowhere = Tidewatch { live: None };
    let url = options
        .url
        .as_deref()
        .unwrap_or("")
        .trim_end_matches('/')
        .to_owned();
    if url.is_empty() {
        return nowhere;
    }

    let instance = options
        .instance
        .or_else(hostname)
        .unwrap_or_else(|| format!("{:016x}", random()));
    let mut resource = vec![
        ("service.name", options.service),
        ("service.instance.id", instance),
    ];
    if let Some(version) = options.version {
        resource.push(("service.version", version));
    }
    let resource: Vec<Value> = resource
        .into_iter()
        .map(|(key, value)| json!({"key": key, "value": {"stringValue": value}}))
        .collect();

    let shared = Arc::new(Shared {
        min_level: options.min_level,
        logs: Buffer::new(options.buffer),
        spans: Buffer::new(options.buffer),
        metrics: Metrics::new(options.max_series),
        wake: Notify::new(),
        stopped: AtomicBool::new(false),
        on_error: options.on_error,
    });
    let plan = Plan {
        url,
        token: options.token,
        resource: json!({"attributes": resource}),
        timeout: options.timeout,
        flush_every: options.flush_every,
        metrics_every: options.metrics_every,
    };
    let (commands, inbox) = mpsc::unbounded_channel();
    let sender = Arc::clone(&shared);
    let started = std::thread::Builder::new()
        .name("tidewatch".to_owned())
        .spawn(move || send_until_stopped(sender, plan, inbox));
    match started {
        Ok(_) => Tidewatch {
            live: Some(Live { shared, commands }),
        },
        Err(error) => {
            shared.tell(Error::new(
                "start",
                format!("no thread to send from: {error}"),
            ));
            nowhere
        }
    }
}

/// This process's connection to Tidewatch. Cheap to clone: every clone is the same connection.
#[derive(Clone)]
pub struct Tidewatch {
    /// `None` when there is nowhere to send: then every method does nothing.
    live: Option<Live>,
}

/// A connection that has somewhere to send.
#[derive(Clone)]
struct Live {
    shared: Arc<Shared>,
    /// What the sender is asked to do. The sender stops when the last of these is dropped,
    /// which is why the layer and the recorder each hold one: an app may drop its `Tidewatch`
    /// once they are installed.
    commands: mpsc::UnboundedSender<Command>,
}

/// What the app's threads and the sender's thread both hold.
struct Shared {
    min_level: Level,
    logs: Buffer<Log>,
    spans: Buffer<ClosedSpan>,
    metrics: Metrics,
    /// Wakes the sender before its time, when a buffer has a batch's worth.
    wake: Notify,
    /// Set when the sender stops. After it, nothing more is kept, because nothing would send it.
    stopped: AtomicBool,
    on_error: OnError,
}

impl Shared {
    fn tell(&self, error: Error) {
        (self.on_error)(&error);
    }
}

/// What the sender is asked to do. It answers by dropping the `oneshot::Sender`, which wakes
/// whoever asked.
enum Command {
    Flush(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
}

impl Tidewatch {
    /// A layer for `tracing_subscriber::registry()`: events become logs, and spans become
    /// spans.
    ///
    /// An event at or above the least level becomes a log: its message is the body, its other
    /// fields and its target are attributes, and if it happened inside a span that is sent, it
    /// carries that span's ids. An event at `ERROR` also marks the span it happened in as
    /// failed, with its message.
    ///
    /// A span at or above the least level is sent when it closes, with its fields as
    /// attributes. A span inside another shares its trace and names it as parent; a span
    /// inside none starts a trace. A span that never closes is never sent.
    ///
    /// **To continue a trace that began in another process**, give the span a field named
    /// `traceparent` holding the header of that name from the request: `traceparent = %header`.
    /// The span joins that trace, as a child of the caller's span. The field may be recorded
    /// after the span is made, but before the span has children or events, since they take the
    /// trace the span had when they happened. [`traceparent`] is the other half.
    pub fn layer(&self) -> TracingLayer {
        TracingLayer(self.clone())
    }

    /// A recorder for the `metrics` crate: install it with `metrics::set_global_recorder`.
    ///
    /// What is sent each time is what happened since the last time it was sent: how much a
    /// counter counted, what a gauge reads now, and how a histogram's new values were spread.
    /// Labels become attributes, and `describe_*!` gives a metric its unit and description.
    /// A value that is not a finite number is not recorded.
    pub fn recorder(&self) -> MetricsRecorder {
        MetricsRecorder(self.clone())
    }

    /// Sends everything waiting, now: logs, spans, and metrics. Resolves once Tidewatch has
    /// them or has refused them, or once it could not be reached, in which case they are kept
    /// for the next send.
    pub async fn flush(&self) {
        self.ask(Command::Flush).await;
    }

    /// Sends everything waiting, as [`Tidewatch::flush`] does, and stops. Call it when the
    /// process is stopping, or its last few seconds of telemetry die with it. After it, events,
    /// spans, and metrics are still accepted, and discarded.
    pub async fn shutdown(&self) {
        self.ask(Command::Shutdown).await;
    }

    async fn ask(&self, command: fn(oneshot::Sender<()>) -> Command) {
        let Some(live) = &self.live else { return };
        let (done, finished) = oneshot::channel();
        if live.commands.send(command(done)).is_err() {
            // The sender has stopped: there is nothing to wait for.
            return;
        }
        // Either way the wait is over: the sender did it, or the sender is gone.
        match finished.await {
            Ok(()) | Err(_) => {}
        }
    }

    /// What records are kept in, unless there is nowhere to send them or the sender has
    /// stopped.
    fn shared(&self) -> Option<&Shared> {
        let shared = &*self.live.as_ref()?.shared;
        (!shared.stopped.load(Ordering::Relaxed)).then_some(shared)
    }
}

impl fmt::Debug for Tidewatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tidewatch")
            .field("connected", &self.live.is_some())
            .finish()
    }
}

/// The W3C `traceparent` of the span this code is running in, to send as the header of that
/// name on a request to another service, so that what it does joins this trace.
///
/// `None` outside any span that is sent to Tidewatch, which is everywhere when there is no
/// Tidewatch to send to. It needs the app's subscriber to be built on
/// `tracing_subscriber::registry()`.
pub fn traceparent() -> Option<String> {
    tracing::Span::current()
        .with_subscriber(|(id, dispatch)| {
            let registry = dispatch.downcast_ref::<Registry>()?;
            let (_, ids) = followed(registry.span(id)?)?;
            Some(format!(
                "00-{}-{}-01",
                trace_hex(ids.trace),
                span_hex(ids.span)
            ))
        })
        .flatten()
}

// ---------------------------------------------------------------------------------------------
// Logs and spans: the layer.
// ---------------------------------------------------------------------------------------------

/// The layer [`Tidewatch::layer`] gives.
pub struct TracingLayer(Tidewatch);

thread_local! {
    /// Whether this thread is the sender's own, or one its runtime started.
    ///
    /// The layer records nothing that happens on those threads, so that sending can never make
    /// more to send. Without this, with the least level at `DEBUG` or `TRACE`, each request's
    /// own events (hyper's, rustls's) would become logs, whose sending would make more: a
    /// client that is never done. At `INFO` the HTTP stack says nothing and the floor alone
    /// would be enough, but the floor is the app's to lower. Every request the client makes,
    /// and everything spawned for it (connections, name lookups), runs on the sender's runtime,
    /// so marking that runtime's threads covers all of it.
    static SENDING: Cell<bool> = const { Cell::new(false) };
}

impl TracingLayer {
    /// Where to keep something at this level, if it is to be kept at all.
    fn keeps(&self, level: Level) -> Option<&Shared> {
        let shared = self.0.shared()?;
        let sending = SENDING.try_with(Cell::get).unwrap_or(false);
        (level <= shared.min_level && !sending).then_some(shared)
    }
}

impl<S> tracing_subscriber::Layer<S> for TracingLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attributes: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        if self.keeps(*attributes.metadata().level()).is_none() {
            return;
        }
        let Some(span) = ctx.span(id) else { return };
        let mut fields = Fields::of_span();
        attributes.record(&mut fields);

        let inside = span.parent().and_then(followed).map(|(_, ids)| ids);
        let (trace, parent) = match (fields.remote, inside) {
            (Some(remote), Some(_) | None) => (remote.trace, Some(remote.span)),
            (None, Some(inside)) => (inside.trace, Some(inside.span)),
            (None, None) => (random_trace(), None),
        };
        let open = OpenSpan {
            ids: Ids {
                trace,
                span: random(),
            },
            parent,
            start: SystemTime::now(),
            started: Instant::now(),
            name: fields.name,
            kind: fields.kind,
            attributes: fields.attributes,
            failure: None,
        };
        // `replace`, not `insert`, which panics if another copy of this layer got here first.
        drop(span.extensions_mut().replace(open));
    }

    fn on_record(&self, id: &span::Id, values: &span::Record<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else { return };
        // Read before the span's own data is locked: formatting a field runs the app's code,
        // which may log, and an event in this span would wait on that lock for ever.
        let mut fields = Fields::of_span();
        values.record(&mut fields);
        let mut extensions = span.extensions_mut();
        let Some(open) = extensions.get_mut::<OpenSpan>() else {
            return;
        };
        for (key, value) in fields.attributes {
            set(&mut open.attributes, key, value);
        }
        if let Some(remote) = fields.remote {
            open.ids.trace = remote.trace;
            open.parent = Some(remote.span);
        }
        open.name = fields.name.or(open.name.take());
        open.kind = fields.kind.or(open.kind);
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
        let level = *event.metadata().level();
        let Some(shared) = self.keeps(level) else {
            return;
        };
        let mut fields = Fields::of_event();
        event.record(&mut fields);
        let body = fields.message.unwrap_or_default();
        let mut attributes = fields.attributes;
        let target = fields
            .target
            .unwrap_or_else(|| event.metadata().target().to_owned());
        set(
            &mut attributes,
            Cow::Borrowed("target"),
            Scalar::Text(target),
        );

        let inside = ctx.event_span(event).and_then(followed);
        match &inside {
            Some((span, _)) if level == Level::ERROR => {
                let mut extensions = span.extensions_mut();
                if let Some(open) = extensions.get_mut::<OpenSpan>() {
                    // The first failure is kept: what follows it is usually its consequence.
                    open.failure.get_or_insert_with(|| body.clone());
                }
            }
            Some(_) | None => {}
        }

        let log = Log {
            time: SystemTime::now(),
            level,
            body,
            attributes,
            inside: inside.map(|(_, ids)| ids),
        };
        if shared.logs.push(log) {
            shared.wake.notify_one();
        }
    }

    fn on_close(&self, id: span::Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else { return };
        let Some(open) = span.extensions_mut().remove::<OpenSpan>() else {
            return;
        };
        let Some(shared) = self.0.shared() else {
            return;
        };
        let closed = ClosedSpan {
            ids: open.ids,
            parent: open.parent,
            name: open.name.map_or(Cow::Borrowed(span.name()), Cow::Owned),
            kind: open.kind.unwrap_or(INTERNAL),
            start: open.start,
            // Measured, not read from the clock again, so that a clock that is set back while
            // the span is open cannot end it before it began. (`checked_add`, because `+`
            // panics on a time too late to hold.)
            end: open
                .start
                .checked_add(open.started.elapsed())
                .unwrap_or(open.start),
            attributes: open.attributes,
            failure: open.failure,
        };
        if shared.spans.push(closed) {
            shared.wake.notify_one();
        }
    }
}

/// The nearest span, from this one outward, that is being sent to Tidewatch, and its ids.
/// Spans below the least level are passed over, so what is inside one of those belongs to the
/// span around it.
fn followed<'a, R>(span: SpanRef<'a, R>) -> Option<(SpanRef<'a, R>, Ids)>
where
    R: LookupSpan<'a>,
{
    span.scope().find_map(|span| {
        let ids = span.extensions().get::<OpenSpan>().map(|open| open.ids)?;
        Some((span, ids))
    })
}

/// Which span, in which trace.
#[derive(Clone, Copy)]
struct Ids {
    trace: u128,
    span: u64,
}

/// A span that has not closed yet. It is kept with the span, in the registry.
struct OpenSpan {
    ids: Ids,
    /// The span this one is inside, here or in the process that called this one.
    parent: Option<u64>,
    start: SystemTime,
    started: Instant,
    /// The name its `otel.name` field gives it, in place of the one in the code.
    name: Option<String>,
    /// The kind its `otel.kind` field gives it.
    kind: Option<u8>,
    attributes: Attributes,
    /// The message of the first `ERROR` event inside it.
    failure: Option<String>,
}

/// A span that closed, waiting to be sent.
struct ClosedSpan {
    ids: Ids,
    parent: Option<u64>,
    name: Cow<'static, str>,
    kind: u8,
    start: SystemTime,
    end: SystemTime,
    attributes: Attributes,
    failure: Option<String>,
}

impl ClosedSpan {
    fn json(&self) -> Value {
        let mut span = json!({
            "traceId": trace_hex(self.ids.trace),
            "spanId": span_hex(self.ids.span),
            "name": self.name,
            "kind": self.kind,
            "startTimeUnixNano": nanos(self.start),
            "endTimeUnixNano": nanos(self.end),
            "attributes": key_values(&self.attributes),
            "status": match &self.failure {
                Some(message) => json!({"code": 2, "message": message}),
                None => json!({"code": 0}),
            },
        });
        if let Some(parent) = self.parent {
            span["parentSpanId"] = json!(span_hex(parent));
        }
        span
    }
}

/// An event, waiting to be sent.
struct Log {
    time: SystemTime,
    level: Level,
    body: String,
    attributes: Attributes,
    /// The span it happened in.
    inside: Option<Ids>,
}

impl Log {
    fn json(&self) -> Value {
        let mut log = json!({
            "timeUnixNano": nanos(self.time),
            "severityNumber": severity(self.level),
            "severityText": self.level.as_str(),
            "body": {"stringValue": self.body},
            "attributes": key_values(&self.attributes),
        });
        if let Some(ids) = self.inside {
            log["traceId"] = json!(trace_hex(ids.trace));
            log["spanId"] = json!(span_hex(ids.span));
        }
        log
    }
}

/// OpenTelemetry's number for a level.
fn severity(level: Level) -> u8 {
    if level == Level::ERROR {
        17
    } else if level == Level::WARN {
        13
    } else if level == Level::INFO {
        9
    } else if level == Level::DEBUG {
        5
    } else {
        1
    }
}

/// A field's value, as one of the kinds OTLP has.
enum Scalar {
    Text(String),
    Bool(bool),
    Int(i64),
    Double(f64),
}

impl Scalar {
    /// A whole number, as one if OTLP's 64 bits hold it and as text if they do not.
    fn whole<N: TryInto<i64> + ToString + Copy>(number: N) -> Self {
        match number.try_into() {
            Ok(number) => Scalar::Int(number),
            Err(_) => Scalar::Text(number.to_string()),
        }
    }

    fn into_text(self) -> String {
        match self {
            Scalar::Text(text) => text,
            Scalar::Bool(flag) => flag.to_string(),
            Scalar::Int(number) => number.to_string(),
            Scalar::Double(number) => number.to_string(),
        }
    }

    fn json(&self) -> Value {
        match self {
            Scalar::Text(text) => json!({"stringValue": text}),
            Scalar::Bool(flag) => json!({"boolValue": flag}),
            Scalar::Int(number) => json!({"intValue": number.to_string()}),
            Scalar::Double(number) if number.is_finite() => json!({"doubleValue": number}),
            // JSON has no number for these, so they go as what they are called.
            Scalar::Double(number) => json!({"stringValue": number.to_string()}),
        }
    }
}

/// The attributes of a log or a span, in the order they were given. A name appears once.
type Attributes = Vec<(Cow<'static, str>, Scalar)>;

/// Gives an attribute its value, in place of any it had.
fn set(attributes: &mut Attributes, key: Cow<'static, str>, value: Scalar) {
    match attributes.iter_mut().find(|(known, _)| *known == key) {
        Some((_, held)) => *held = value,
        None => attributes.push((key, value)),
    }
}

fn key_values(attributes: &Attributes) -> Value {
    attributes
        .iter()
        .map(|(key, value)| json!({"key": key, "value": value.json()}))
        .collect()
}

/// Reads the fields of an event or a span.
struct Fields {
    /// Whether these are a span's fields. An event's are read a little differently.
    of_span: bool,
    /// An event's `message`.
    message: Option<String>,
    /// The target the `log` crate gave, for an event that came through it. `tracing` knows
    /// such an event only as `log`.
    target: Option<String>,
    /// The trace a span's `traceparent` field says it continues.
    remote: Option<Ids>,
    /// What a span's `otel.name` field says to call it.
    name: Option<String>,
    /// What a span's `otel.kind` field says it is.
    kind: Option<u8>,
    attributes: Attributes,
}

impl Fields {
    fn of_span() -> Self {
        Self {
            of_span: true,
            message: None,
            target: None,
            remote: None,
            name: None,
            kind: None,
            attributes: Vec::new(),
        }
    }

    fn of_event() -> Self {
        Self {
            of_span: false,
            ..Self::of_span()
        }
    }

    fn take(&mut self, field: &Field, value: Scalar) {
        let name = field.name();
        if self.of_span && name == "traceparent" {
            // Never an attribute: it says where the span belongs, and the span's ids say that.
            self.remote = remote_parent(&value.into_text()).or(self.remote);
        } else if self.of_span && name == "otel.name" {
            // The two fields `tracing-opentelemetry` reads the same way: what to call the
            // span, when the code cannot know until it runs, and what kind of work it is.
            self.name = Some(value.into_text()).filter(|name| !name.is_empty());
        } else if self.of_span && name == "otel.kind" {
            self.kind = span_kind(&value.into_text()).or(self.kind);
        } else if !self.of_span && name == "message" {
            self.message = Some(value.into_text());
        } else if !self.of_span && name == "log.target" {
            self.target = Some(value.into_text());
        } else {
            set(&mut self.attributes, Cow::Borrowed(name), value);
        }
    }
}

impl tracing::field::Visit for Fields {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.take(field, Scalar::Double(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.take(field, Scalar::Int(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.take(field, Scalar::whole(value));
    }

    fn record_i128(&mut self, field: &Field, value: i128) {
        self.take(field, Scalar::whole(value));
    }

    fn record_u128(&mut self, field: &Field, value: u128) {
        self.take(field, Scalar::whole(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.take(field, Scalar::Bool(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.take(field, Scalar::Text(value.to_owned()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.take(field, Scalar::Text(format!("{value:?}")));
    }
}

/// OpenTelemetry's number for a span that is neither answering a request nor making one.
const INTERNAL: u8 = 1;

/// OpenTelemetry's number for the kind of span a word names, whatever its case.
fn span_kind(word: &str) -> Option<u8> {
    match word.trim_matches('"').to_ascii_lowercase().as_str() {
        "internal" => Some(INTERNAL),
        "server" => Some(2),
        "client" => Some(3),
        "producer" => Some(4),
        "consumer" => Some(5),
        _ => None,
    }
}

/// The trace and span a W3C `traceparent` names: `00-<32 hex>-<16 hex>-<2 hex>`, in lowercase,
/// neither id all zeros. Anything else is not one.
fn remote_parent(header: &str) -> Option<Ids> {
    // A string given with `?` arrives in quotes.
    let mut parts = header.trim().trim_matches('"').split('-');
    let (version, trace, span, flags) =
        (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    let hex = |text: &str, length: usize| {
        text.len() == length
            && text
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    };
    if parts.next().is_some()
        || version != "00"
        || !hex(trace, 32)
        || !hex(span, 16)
        || !hex(flags, 2)
    {
        return None;
    }
    let trace = u128::from_str_radix(trace, 16)
        .ok()
        .filter(|trace| *trace != 0)?;
    let span = u64::from_str_radix(span, 16)
        .ok()
        .filter(|span| *span != 0)?;
    Some(Ids { trace, span })
}

fn trace_hex(trace: u128) -> String {
    format!("{trace:032x}")
}

fn span_hex(span: u64) -> String {
    format!("{span:016x}")
}

/// A time as OTLP's JSON has it: nanoseconds since 1970, in decimal, as a string.
fn nanos(time: SystemTime) -> String {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos())
        .to_string()
}

/// Eight random bytes, never all zero, for a span's id.
fn random() -> u64 {
    let mut bytes = [0; 8];
    let random = match getrandom::fill(&mut bytes) {
        Ok(()) => u64::from_ne_bytes(bytes),
        // The system gave no randomness. The standard library keeps some of its own, made as
        // the process started, and gives a different number each time it is asked this way.
        Err(_) => std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish(),
    };
    random.max(1)
}

/// Sixteen random bytes, never all zero, for a trace's id.
fn random_trace() -> u128 {
    (u128::from(random()) << 64) | u128::from(random())
}

// ---------------------------------------------------------------------------------------------
// Metrics: the recorder.
// ---------------------------------------------------------------------------------------------

/// The recorder [`Tidewatch::recorder`] gives.
pub struct MetricsRecorder(Tidewatch);

impl MetricsRecorder {
    /// The series a handle is for, or `None` for a handle that does nothing: there is nowhere
    /// to send, or there are as many series as are allowed.
    ///
    /// Each `register_*` below gives it to `from_arc` in a `match`, not by passing `from_arc`
    /// to a combinator, so that this file compiles against `metrics` 0.24 and 0.25 alike: 0.25
    /// takes a trait object, which an argument turns into and a function's name does not.
    fn series<T: Default>(
        &self,
        of: fn(&Metrics) -> &Series<T>,
        key: &metrics::Key,
    ) -> Option<Arc<T>> {
        self.0.shared()?.metrics.series(of, key)
    }

    fn describe(
        &self,
        kind: Kind,
        name: &metrics::KeyName,
        unit: Option<metrics::Unit>,
        description: &str,
    ) {
        let Some(shared) = self.0.shared() else {
            return;
        };
        let described = Described {
            unit: unit.map_or("", |unit| unit.as_canonical_label()),
            description: description.to_owned(),
        };
        lock(&shared.metrics.described).insert((kind, name.as_str().to_owned()), described);
    }
}

impl metrics::Recorder for MetricsRecorder {
    fn describe_counter(
        &self,
        key: metrics::KeyName,
        unit: Option<metrics::Unit>,
        description: metrics::SharedString,
    ) {
        self.describe(Kind::Counter, &key, unit, &description);
    }

    fn describe_gauge(
        &self,
        key: metrics::KeyName,
        unit: Option<metrics::Unit>,
        description: metrics::SharedString,
    ) {
        self.describe(Kind::Gauge, &key, unit, &description);
    }

    fn describe_histogram(
        &self,
        key: metrics::KeyName,
        unit: Option<metrics::Unit>,
        description: metrics::SharedString,
    ) {
        self.describe(Kind::Histogram, &key, unit, &description);
    }

    fn register_counter(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Counter {
        match self.series(|all| &all.counters, key) {
            Some(series) => metrics::Counter::from_arc(series),
            None => metrics::Counter::noop(),
        }
    }

    fn register_gauge(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Gauge {
        match self.series(|all| &all.gauges, key) {
            Some(series) => metrics::Gauge::from_arc(series),
            None => metrics::Gauge::noop(),
        }
    }

    fn register_histogram(
        &self,
        key: &metrics::Key,
        _metadata: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        match self.series(|all| &all.histograms, key) {
            Some(series) => metrics::Histogram::from_arc(series),
            None => metrics::Histogram::noop(),
        }
    }
}

/// The three kinds of metric the `metrics` crate has. A name may be used once for each.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Counter,
    Gauge,
    Histogram,
}

/// What `describe_*!` said of a metric.
#[derive(Clone, Default)]
struct Described {
    unit: &'static str,
    description: String,
}

/// Every series of one kind, by its name and labels.
type Series<T> = RwLock<HashMap<metrics::Key, Arc<T>>>;

/// Every metric the app has recorded, and how much of each Tidewatch already has.
struct Metrics {
    counters: Series<CounterState>,
    gauges: Series<GaugeState>,
    histograms: Series<HistogramState>,
    described: Mutex<HashMap<(Kind, String), Described>>,
    /// How many series there are, of all three kinds.
    series: AtomicUsize,
    max_series: usize,
    /// How many times a new series was refused because there were `max_series` already.
    refused: AtomicU64,
    /// When Tidewatch last took what had been counted: where the next send's interval starts.
    since: Mutex<SystemTime>,
}

impl Metrics {
    fn new(max_series: usize) -> Self {
        Self {
            counters: RwLock::default(),
            gauges: RwLock::default(),
            histograms: RwLock::default(),
            described: Mutex::default(),
            series: AtomicUsize::new(0),
            max_series,
            refused: AtomicU64::new(0),
            since: Mutex::new(SystemTime::now()),
        }
    }

    /// The series with this name and labels, made if it is new. `None` when it is new and
    /// there are as many series as are allowed.
    ///
    /// The `metrics` macros come here every time they are used, so the usual path is one read
    /// lock and one lookup.
    fn series<T: Default>(
        &self,
        of: fn(&Self) -> &Series<T>,
        key: &metrics::Key,
    ) -> Option<Arc<T>> {
        let known = read(of(self)).get(key).cloned();
        if known.is_some() {
            return known;
        }
        let mut all = write(of(self));
        if let Some(known) = all.get(key) {
            return Some(Arc::clone(known));
        }
        if self.series.load(Ordering::Relaxed) >= self.max_series {
            self.refused.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        self.series.fetch_add(1, Ordering::Relaxed);
        let made = Arc::<T>::default();
        all.insert(key.clone(), Arc::clone(&made));
        Some(made)
    }

    /// Everything there is to send now, as of `now`. What it gives back must then be given to
    /// [`Metrics::settle`] or [`Metrics::restore`], by whether Tidewatch took it.
    fn collect(&self, now: SystemTime) -> Collected {
        let since = nanos(*lock(&self.since));
        let now = nanos(now);
        let mut collected = Collected::default();

        let mut sums: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for (key, state) in read(&self.counters).iter() {
            let total = state.total.load(Ordering::Relaxed);
            let delta = total.wrapping_sub(state.sent.load(Ordering::Relaxed));
            // A counter that has counted nothing is still sent once, so that it is seen to
            // exist before the first thing it counts.
            if delta == 0 && state.announced.load(Ordering::Relaxed) {
                continue;
            }
            sums.entry(key.name().to_owned()).or_default().push(json!({
                "attributes": labels(key),
                "startTimeUnixNano": since,
                "timeUnixNano": now,
                "asInt": delta.to_string(),
            }));
            collected.counters.push((Arc::clone(state), total));
        }
        for (name, points) in sums {
            let sum =
                json!({"aggregationTemporality": 1, "isMonotonic": true, "dataPoints": points});
            collected
                .metrics
                .push(self.metric(Kind::Counter, name, "sum", sum));
        }

        let mut gauges: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for (key, state) in read(&self.gauges).iter() {
            let Some(value) = lock(&state.value).filter(|value| value.is_finite()) else {
                continue;
            };
            gauges
                .entry(key.name().to_owned())
                .or_default()
                .push(json!({
                    "attributes": labels(key),
                    "timeUnixNano": now,
                    "asDouble": value,
                }));
        }
        for (name, points) in gauges {
            let gauge = json!({"dataPoints": points});
            collected
                .metrics
                .push(self.metric(Kind::Gauge, name, "gauge", gauge));
        }

        let mut histograms: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for (key, state) in read(&self.histograms).iter() {
            let taken = std::mem::take(&mut *lock(&state.values));
            if taken.count == 0 {
                continue;
            }
            let mut point = json!({
                "attributes": labels(key),
                "startTimeUnixNano": since,
                "timeUnixNano": now,
                "count": taken.count.to_string(),
                "min": taken.min,
                "max": taken.max,
                "scale": SCALE,
                "zeroCount": taken.zeros.to_string(),
                "positive": buckets(&taken.positive),
            });
            // Finite values can still add up to more than a number holds.
            if taken.sum.is_finite() {
                point["sum"] = json!(taken.sum);
            }
            if !taken.negative.is_empty() {
                point["negative"] = buckets(&taken.negative);
            }
            histograms
                .entry(key.name().to_owned())
                .or_default()
                .push(point);
            collected.histograms.push((Arc::clone(state), taken));
        }
        for (name, points) in histograms {
            let histogram = json!({"aggregationTemporality": 1, "dataPoints": points});
            collected.metrics.push(self.metric(
                Kind::Histogram,
                name,
                "exponentialHistogram",
                histogram,
            ));
        }

        collected
    }

    /// One metric as OTLP has it: its name, what was said of it, and its data.
    fn metric(&self, kind: Kind, name: String, shape: &str, data: Value) -> Value {
        let key = (kind, name);
        let described = lock(&self.described).get(&key).cloned().unwrap_or_default();
        json!({
            "name": key.1,
            "description": described.description,
            "unit": described.unit,
            shape: data,
        })
    }

    /// Tidewatch has what was collected, or refused it for good: either way it is not sent
    /// again, and the next send starts counting from `now`.
    fn settle(&self, collected: Collected, now: SystemTime) {
        for (state, total) in collected.counters {
            state.sent.store(total, Ordering::Relaxed);
            state.announced.store(true, Ordering::Relaxed);
        }
        *lock(&self.since) = now;
    }

    /// Tidewatch could not be given what was collected, so it is put back: the next send
    /// covers this interval and its own. Counters need nothing, since what they have sent is
    /// only moved on by [`Metrics::settle`].
    fn restore(&self, collected: Collected) {
        for (state, taken) in collected.histograms {
            lock(&state.values).merge(taken);
        }
    }
}

/// What one send of metrics carries, and what to do about it afterwards.
#[derive(Default)]
struct Collected {
    /// The metrics, as OTLP has them.
    metrics: Vec<Value>,
    /// Each counter sent, and the total it had reached.
    counters: Vec<(Arc<CounterState>, u64)>,
    /// Each histogram sent, and the values taken out of it.
    histograms: Vec<(Arc<HistogramState>, Histogram)>,
}

fn labels(key: &metrics::Key) -> Value {
    key.labels()
        .map(|label| json!({"key": label.key(), "value": {"stringValue": label.value()}}))
        .collect()
}

/// A counter: everything it has counted, and how much of that Tidewatch has.
#[derive(Default)]
struct CounterState {
    total: AtomicU64,
    /// The total as of the last send Tidewatch took.
    sent: AtomicU64,
    /// Whether Tidewatch has been told of this counter at all.
    announced: AtomicBool,
}

impl metrics::CounterFn for CounterState {
    fn increment(&self, value: u64) {
        self.total.fetch_add(value, Ordering::Relaxed);
    }

    /// Says what the total is, for a count kept somewhere else. A total below the one already
    /// known is ignored: a counter does not go down.
    fn absolute(&self, value: u64) {
        self.total.fetch_max(value, Ordering::Relaxed);
    }
}

/// A gauge: what it reads now, once it has read anything.
#[derive(Default)]
struct GaugeState {
    value: Mutex<Option<f64>>,
}

impl metrics::GaugeFn for GaugeState {
    fn increment(&self, value: f64) {
        let mut held = lock(&self.value);
        *held = Some(held.unwrap_or(0.0) + value);
    }

    fn decrement(&self, value: f64) {
        let mut held = lock(&self.value);
        *held = Some(held.unwrap_or(0.0) - value);
    }

    fn set(&self, value: f64) {
        *lock(&self.value) = Some(value);
    }
}

/// A histogram: the values recorded since Tidewatch last took them.
#[derive(Default)]
struct HistogramState {
    values: Mutex<Histogram>,
}

impl metrics::HistogramFn for HistogramState {
    fn record(&self, value: f64) {
        lock(&self.values).record(value, 1);
    }

    fn record_many(&self, value: f64, count: usize) {
        lock(&self.values).record(value, u64::try_from(count).unwrap_or(u64::MAX));
    }
}

/// Values, as OpenTelemetry's exponential histogram keeps them: how many, their sum, the least
/// and the greatest, and how many fell in each bucket. See [`bucket`].
#[derive(Default)]
struct Histogram {
    count: u64,
    sum: f64,
    /// Meaningless while `count` is 0.
    min: f64,
    /// Meaningless while `count` is 0.
    max: f64,
    /// How many were exactly 0.
    zeros: u64,
    /// How many were in each bucket above 0, by the bucket's index.
    positive: BTreeMap<i32, u64>,
    /// How many were in each bucket below 0, by the index of the bucket their size is in.
    negative: BTreeMap<i32, u64>,
}

impl Histogram {
    fn record(&mut self, value: f64, times: u64) {
        if !value.is_finite() || times == 0 {
            return;
        }
        if self.count == 0 {
            self.min = value;
            self.max = value;
        } else {
            self.min = self.min.min(value);
            self.max = self.max.max(value);
        }
        self.count = self.count.saturating_add(times);
        self.sum += value * times as f64;
        if value == 0.0 {
            self.zeros = self.zeros.saturating_add(times);
        } else {
            let side = if value > 0.0 {
                &mut self.positive
            } else {
                &mut self.negative
            };
            let held = side.entry(bucket(value.abs())).or_default();
            *held = held.saturating_add(times);
        }
    }

    fn merge(&mut self, other: Histogram) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other;
            return;
        }
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        self.count = self.count.saturating_add(other.count);
        self.sum += other.sum;
        self.zeros = self.zeros.saturating_add(other.zeros);
        for (ours, theirs) in [
            (&mut self.positive, other.positive),
            (&mut self.negative, other.negative),
        ] {
            for (index, times) in theirs {
                let held = ours.entry(index).or_default();
                *held = held.saturating_add(times);
            }
        }
    }
}

/// The index of the bucket a value above 0 belongs in.
///
/// Bucket `i` holds the values above `base^i` and up to `base^(i+1)`, where `base` is
/// `2^(1/8)`: eight buckets between each power of two and the next. So a value `v` belongs in
/// bucket `ceil(log2(v) * 8) - 1`, and a power of two is the top of its bucket: 1 is in bucket
/// -1, 2 in bucket 7.
///
/// Worked out from the logarithm alone, a value at or next to a power of two can land one
/// bucket off, because the logarithm is rounded. So the power of two is read from the number's
/// own bits, which is exact, and the logarithm only places the value among the eight buckets
/// above that power.
fn bucket(value: f64) -> i32 {
    // The few values smaller than the smallest ordinary number share its bucket.
    let bits = value.max(f64::MIN_POSITIVE).to_bits();
    // A number is `1.fraction * 2^exponent`. These are those two parts.
    let exponent = ((bits >> 52) & 0x7ff) as i32 - 1023;
    let fraction = bits & ((1 << 52) - 1);
    if fraction == 0 {
        // Exactly `2^exponent`: the top of the last bucket below it.
        return exponent * BUCKETS_PER_DOUBLING - 1;
    }
    // The same fraction with an exponent of 0 is the value over `2^exponent`: between 1 and 2.
    let over = f64::from_bits(fraction | (1023 << 52));
    let above = (over.log2() * f64::from(BUCKETS_PER_DOUBLING)).floor() as i32;
    exponent * BUCKETS_PER_DOUBLING + above.clamp(0, BUCKETS_PER_DOUBLING - 1)
}

/// Buckets as OTLP has them: the index of the first that holds anything, and the count in it
/// and in each one after it, up to the last that holds anything.
///
/// Values far apart make many empty buckets between them. That is bounded by what a number can
/// hold: about 16,000 buckets at this scale, for a histogram given both the smallest and the
/// largest numbers there are.
fn buckets(counts: &BTreeMap<i32, u64>) -> Value {
    let (Some(first), Some(last)) = (counts.keys().next(), counts.keys().next_back()) else {
        return json!({"offset": 0, "bucketCounts": []});
    };
    let dense: Vec<String> = (*first..=*last)
        .map(|index| counts.get(&index).copied().unwrap_or(0).to_string())
        .collect();
    json!({"offset": first, "bucketCounts": dense})
}

// ---------------------------------------------------------------------------------------------
// Keeping and sending.
// ---------------------------------------------------------------------------------------------

/// Records waiting to be sent, oldest first, and never more than `capacity` of them.
struct Buffer<T> {
    records: Mutex<VecDeque<T>>,
    capacity: usize,
    /// How many were dropped since that was last told to `on_error`.
    dropped: AtomicU64,
}

impl<T> Buffer<T> {
    fn new(capacity: usize) -> Self {
        Self {
            records: Mutex::default(),
            capacity,
            dropped: AtomicU64::new(0),
        }
    }

    /// Keeps a record, or drops and counts it if the buffer is full. Says whether there is now
    /// exactly a batch's worth, which is when to wake the sender: said once per batch, so that
    /// a buffer that stays full while Tidewatch is down does not wake it for every record.
    fn push(&self, record: T) -> bool {
        let mut records = lock(&self.records);
        if records.len() >= self.capacity {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        records.push_back(record);
        records.len() == BATCH
    }

    /// Takes the oldest records out, up to a batch of them.
    fn take(&self) -> Vec<T> {
        let mut records = lock(&self.records);
        let batch = records.len().min(BATCH);
        let later = records.split_off(batch);
        std::mem::replace(&mut *records, later).into()
    }

    /// Puts back a batch that could not be sent, ahead of what has arrived since. If that is
    /// more than the buffer holds, the newest are dropped and counted.
    fn put_back(&self, batch: Vec<T>) {
        let mut records = lock(&self.records);
        for record in batch.into_iter().rev() {
            records.push_front(record);
        }
        let over = records.len().saturating_sub(self.capacity);
        records.truncate(self.capacity);
        self.dropped
            .fetch_add(u64::try_from(over).unwrap_or(u64::MAX), Ordering::Relaxed);
    }
}

/// One of the three things sent, and how OTLP spells it.
struct Signal {
    /// What it is called in an error.
    name: &'static str,
    path: &'static str,
    /// The three names that wrap its records, outermost first.
    wrapping: [&'static str; 3],
    /// Where an answer says how many it rejected.
    rejected: &'static str,
}

const LOGS: Signal = Signal {
    name: "logs",
    path: "/v1/logs",
    wrapping: ["resourceLogs", "scopeLogs", "logRecords"],
    rejected: "rejectedLogRecords",
};

const SPANS: Signal = Signal {
    name: "spans",
    path: "/v1/traces",
    wrapping: ["resourceSpans", "scopeSpans", "spans"],
    rejected: "rejectedSpans",
};

const METRICS: Signal = Signal {
    name: "metrics",
    path: "/v1/metrics",
    wrapping: ["resourceMetrics", "scopeMetrics", "metrics"],
    rejected: "rejectedDataPoints",
};

/// What the sender is started with.
struct Plan {
    url: String,
    token: Token,
    /// The resource every request names: the service, which copy of it, and its version.
    resource: Value,
    timeout: Duration,
    flush_every: Duration,
    metrics_every: Duration,
}

/// The sender's thread: a small runtime of its own, on which everything is sent until the
/// sender is told to stop or nothing is left that could tell it.
///
/// It has a thread and a runtime to itself for two reasons. What the HTTP client logs while
/// sending must not become something to send (see [`SENDING`]), and the only sure way to tell
/// the client's own requests from the app's is that they run somewhere the app's do not. And
/// an app whose own runtime is busy, or stuck, still has its telemetry sent.
fn send_until_stopped(shared: Arc<Shared>, plan: Plan, inbox: mpsc::UnboundedReceiver<Command>) {
    SENDING.set(true);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        // The threads the runtime starts, to look names up on.
        .on_thread_start(|| SENDING.set(true))
        .build();
    let http = reqwest::Client::builder()
        .timeout(plan.timeout)
        // A redirect means the address is wrong. Followed, it would turn the request into a
        // `GET` and report whatever came of that; refused, it is reported as what it is.
        .redirect(reqwest::redirect::Policy::none())
        .build();
    let (runtime, http) = match (runtime, http) {
        (Ok(runtime), Ok(http)) => (runtime, http),
        (Err(error), Ok(_) | Err(_)) => return cannot_start(&shared, &error),
        (Ok(_), Err(error)) => return cannot_start(&shared, &error),
    };
    let sender = Sender {
        shared,
        http,
        url: plan.url,
        token: plan.token,
        resource: plan.resource,
        unreachable: Cell::new(false),
    };
    runtime.block_on(sender.run(inbox, plan.flush_every, plan.metrics_every));
    // Not waited for: a name lookup that is still going must not hold the thread.
    runtime.shutdown_background();
}

fn cannot_start(shared: &Shared, error: &dyn std::error::Error) {
    shared.stopped.store(true, Ordering::Relaxed);
    shared.tell(Error::new("start", causes(error)));
}

/// What sends to Tidewatch. There is one, on its own thread.
struct Sender {
    shared: Arc<Shared>,
    http: reqwest::Client,
    /// Tidewatch's address, with no `/` at its end.
    url: String,
    token: Token,
    resource: Value,
    /// Whether the last request got no answer, or was told to try later. While this is so,
    /// further failures of that kind are not told to `on_error`: Tidewatch being down is one
    /// line, not one for every send until it is back.
    unreachable: Cell<bool>,
}

/// What became of one request. Whatever went wrong has been told to `on_error` already.
enum Outcome {
    /// Tidewatch has it.
    Taken,
    /// Tidewatch could not be reached, or said to try later: worth sending again.
    Later,
    /// Tidewatch refused it, and would again.
    Refused,
}

impl Sender {
    async fn run(
        self,
        mut inbox: mpsc::UnboundedReceiver<Command>,
        flush_every: Duration,
        metrics_every: Duration,
    ) {
        let mut records_due = every(flush_every);
        let mut metrics_due = every(metrics_every);
        loop {
            tokio::select! {
                command = inbox.recv() => match command {
                    Some(Command::Flush(done)) => {
                        self.send_everything().await;
                        drop(done);
                    }
                    Some(Command::Shutdown(done)) => {
                        self.stop().await;
                        drop(done);
                        return;
                    }
                    // The layer, the recorder, and every `Tidewatch` are gone.
                    None => return self.stop().await,
                },
                _ = records_due.tick() => self.send_records().await,
                _ = metrics_due.tick() => self.send_metrics().await,
                () = self.shared.wake.notified() => self.send_records().await,
            }
        }
    }

    /// Sends what is waiting and takes no more.
    async fn stop(&self) {
        self.shared.stopped.store(true, Ordering::Relaxed);
        self.send_everything().await;
    }

    async fn send_everything(&self) {
        tokio::join!(self.send_records(), self.send_metrics());
    }

    async fn send_records(&self) {
        tokio::join!(
            self.send_buffered(&self.shared.logs, &LOGS, Log::json),
            self.send_buffered(&self.shared.spans, &SPANS, ClosedSpan::json),
        );
    }

    /// Sends everything in a buffer, a batch at a time, stopping at the first batch Tidewatch
    /// could not be given: that one goes back in the buffer for the next time.
    async fn send_buffered<T>(&self, buffer: &Buffer<T>, signal: &Signal, json: fn(&T) -> Value) {
        let dropped = buffer.dropped.swap(0, Ordering::Relaxed);
        if dropped > 0 {
            self.shared.tell(Error::new(
                format!("keep {dropped} {}", signal.name),
                format!("{} were already waiting to be sent", buffer.capacity),
            ));
        }
        loop {
            let batch = buffer.take();
            if batch.is_empty() {
                return;
            }
            let records = batch.iter().map(json).collect();
            match self.post(signal, records).await {
                Outcome::Taken | Outcome::Refused => {}
                Outcome::Later => return buffer.put_back(batch),
            }
        }
    }

    async fn send_metrics(&self) {
        let metrics = &self.shared.metrics;
        let refused = metrics.refused.swap(0, Ordering::Relaxed);
        if refused > 0 {
            self.shared.tell(Error::new(
                "record metrics",
                format!(
                    "{refused} were for a new series, and there are {} series already",
                    metrics.max_series
                ),
            ));
        }
        let now = SystemTime::now();
        let mut collected = metrics.collect(now);
        if collected.metrics.is_empty() {
            return metrics.settle(collected, now);
        }
        match self
            .post(&METRICS, std::mem::take(&mut collected.metrics))
            .await
        {
            Outcome::Taken | Outcome::Refused => metrics.settle(collected, now),
            Outcome::Later => metrics.restore(collected),
        }
    }

    /// Sends one request, tells `on_error` whatever went wrong with it, and says what became
    /// of it.
    async fn post(&self, signal: &Signal, records: Vec<Value>) -> Outcome {
        let doing = format!("send {}", signal.name);
        let [resources, scopes, items] = signal.wrapping;
        let body = json!({
            resources: [{
                "resource": self.resource,
                scopes: [{"scope": {"name": SCOPE}, items: records}],
            }],
        });
        // Read for every request: Kubernetes replaces the file.
        let token = match self.token.read() {
            Ok(token) => token,
            Err(message) => return self.later(Error::new(doing, message)),
        };
        let sent = self
            .http
            .post(format!("{}{}", self.url, signal.path))
            .bearer_auth(token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .send()
            .await;
        let response = match sent {
            Ok(response) => response,
            Err(error) => return self.later(Error::new(doing, causes(&error))),
        };
        let status = response.status().as_u16();
        // An answer whose body cannot be read is judged by its status alone.
        let text = response.text().await.unwrap_or_default();
        let answer: Value = serde_json::from_str(&text).unwrap_or_default();

        if (200..300).contains(&status) {
            self.unreachable.set(false);
            if let Some(message) = rejection(&answer, signal) {
                self.shared.tell(Error {
                    status: Some(status),
                    ..Error::new(doing, message)
                });
            }
            return Outcome::Taken;
        }
        let refusal = &answer["error"];
        let error = Error {
            doing,
            message: match refusal["message"].as_str() {
                Some(message) => message.to_owned(),
                // Not Tidewatch's own words: a load balancer's page, say.
                None => format!(
                    "HTTP {status}: {}",
                    text.chars().take(200).collect::<String>()
                ),
            },
            status: Some(status),
            code: refusal["code"].as_str().map(str::to_owned),
        };
        if status == 429 || status >= 500 {
            return self.later(error);
        }
        self.unreachable.set(false);
        self.shared.tell(error);
        Outcome::Refused
    }

    /// Tidewatch could not be given something just now. That is told when it starts, and not
    /// again until something has got through.
    fn later(&self, error: Error) -> Outcome {
        if !self.unreachable.replace(true) {
            self.shared.tell(error);
        }
        Outcome::Later
    }
}

/// What an answer that took a request says it rejected out of it, if anything. What was
/// rejected is not sent again: Tidewatch would reject it again.
fn rejection(answer: &Value, signal: &Signal) -> Option<String> {
    let partial = answer.get("partialSuccess")?;
    // The count is a 64-bit integer, which OTLP's JSON may give as a number or as a string.
    let count = &partial[signal.rejected];
    let count = count
        .as_u64()
        .or_else(|| count.as_str()?.parse().ok())
        .unwrap_or(0);
    let why = partial["errorMessage"].as_str().unwrap_or("");
    if count == 0 && why.is_empty() {
        return None;
    }
    Some(format!("Tidewatch rejected {count} of them: {why}"))
}

/// A timer that first fires one period from now. The period is held between a millisecond and
/// an hour: a timer cannot have a period of nothing, and what is sent more than a day late is
/// refused.
fn every(period: Duration) -> tokio::time::Interval {
    let period = period.clamp(Duration::from_millis(1), Duration::from_secs(60 * 60));
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// An error and what caused it, in one line.
fn causes(error: &dyn std::error::Error) -> String {
    let mut line = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        line.push_str(": ");
        line.push_str(&error.to_string());
        cause = error.source();
    }
    line
}

/// An environment variable, if it is set to something.
fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// This machine's name, which in Kubernetes is the pod's.
fn hostname() -> Option<String> {
    let named = |name: String| Some(name.trim().to_owned()).filter(|name| !name.is_empty());
    env("HOSTNAME").and_then(named).or_else(|| {
        std::fs::read_to_string("/etc/hostname")
            .ok()
            .and_then(named)
    })
}

// A lock is only poisoned if a thread panicked while holding it. Nothing here does, and if
// something did, what the lock guards is still the best there is: so the poison is ignored.

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}
