# Tidewatch's telemetry client for Rust

[`tidewatch.rs`](tidewatch.rs) is the whole client: one file that turns what an app already
says through the `tracing` and `metrics` crates into logs, spans, and metrics in Tidewatch.
It does not declare or report on monitors; a Rust app does that over plain HTTP
([the API's reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md)).

**To use it, depend on it**, from the public repository
[attunehq/tidewatch-client](https://github.com/attunehq/tidewatch-client), by version
([the README above this one](../README.md) says how versions work):

```toml
tidewatch-client = { git = "https://github.com/attunehq/tidewatch-client", tag = "v0.1.1" }
```

To take a newer version, change the tag. An old one keeps working: the API it speaks is
OpenTelemetry's, and versioned (`/v1`). Nothing yet tells an app that its version has fallen
behind, as Tidewatch does for the TypeScript client.

**It must share the app's `metrics`.** A recorder hears only the version of `metrics` it was
built against, and the client builds against 0.24 or 0.25, whichever Cargo gives it. Left to
itself Cargo gives it the newest, so in an app that records with 0.24,
`metrics::set_global_recorder(tidewatch.recorder())` does not compile, and the compiler says
that two versions of `metrics` are in use. `cargo tree -i metrics` shows them, and this makes
them one:

```sh
cargo update -p metrics@0.25.1 --precise 0.24.6    # the client's, to the app's
```

## Connect, then log and count as usual

```rust
use tidewatch_client as tidewatch;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = tidewatch::Options::from_env("server"); // this process, among its project's
    let tidewatch = tidewatch::connect(match option_env!("APP_VERSION") {
        Some(version) if !version.is_empty() => options.version(version), // which build: see below
        _ => options,
    });
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(tidewatch.layer())
        .init();
    metrics::set_global_recorder(tidewatch.recorder())?;

    serve().await;

    // The last few seconds of telemetry are still waiting to be sent.
    tidewatch.shutdown().await;
    Ok(())
}
```

From then on the app's own `tracing` and `metrics` calls are what Tidewatch gets:

| The app writes | Tidewatch gets |
| - | - |
| `tracing::info!(county = "king", "swept {pages} pages")` | A log: the message, the level, each field as an attribute, and the `target` it was written in. Inside a span, it carries the span's ids. |
| `tracing::error!("the county's site is down")` | A log, and the span it happened in is marked failed, with that message. |
| `#[tracing::instrument]`, `info_span!("sweep county")` | A span, sent when it closes: its name, when it began and ended, and its fields as attributes. A span inside another is its child, in the same trace. |
| `info_span!("request", otel.name = %route, otel.kind = "server")` | The same, called what `otel.name` says and not `request`, for a name the code cannot know until it runs. `otel.kind` is `server` for answering a request and `client` for making one. Both may be recorded after the span is made. |
| `metrics::counter!("jobs.done").increment(1)` | How many were counted since the last send. |
| `metrics::gauge!("queue.depth").set(12.0)` | What it reads now, every send. |
| `metrics::histogram!("request.duration").record(20.1)` | How the values recorded since the last send were spread: how many, their sum, the least and greatest, and counts in buckets about 9% wide. |

Labels (`"queue" => "sweeps"`) become attributes, and `metrics::describe_counter!` and its
kin give a metric its unit and description.

Events and spans below `INFO` are not sent unless `Options::min_level` says otherwise. That is
the client's own floor: the app's other layers see what they saw before. Logs and spans are
sent every 5 seconds, or as soon as 500 are waiting; metrics every minute.

## Say which build is running

`version` is sent as `service.version`. Tidewatch shows it beside the service on its app's
page, marks the page's charts where a version first sent, and lists, on an incident's page, a
version that arrived as the trouble began. So say what tells one deploy from the next: **the
tag the build was made for, if a tagged release built it, and otherwise the short SHA of its
commit.** The crate's version (`CARGO_PKG_VERSION`) is usually the same from one deploy to the
next, and then nothing is marked and nothing listed.

The build has to be told, since git's files are seldom in a container's build. Whatever
builds the image works it out and passes it, and the Dockerfile hands it to the compiler:

```sh
version=$(git describe --tags --exact-match 2>/dev/null || git rev-parse --short=7 HEAD)
docker build --build-arg APP_VERSION="$version" .
```

```dockerfile
ARG APP_VERSION=
RUN cargo build --release
```

`option_env!` reads it as the app compiles. A build nobody told, as `cargo run` on a laptop
is, sends no version, which is truer than a made-up one. `APP_VERSION` is only this example's
name for it.

## One trace across services

A trace continues into another service when the caller sends a `traceparent` header and the
service that is called reads it.

```rust
// Calling: the header names the span this code is running in.
if let Some(header) = tidewatch::traceparent() {
    request = request.header("traceparent", header);
}

// Called: a span given the header in a field of that name joins the caller's trace.
let header = request.headers().get("traceparent").and_then(|value| value.to_str().ok());
let span = tracing::info_span!("sweep", traceparent = header.unwrap_or_default());
```

The field can also be recorded on a span that already exists
(`span.record("traceparent", header)`), as long as that is before anything happens inside it.
`tidewatch::traceparent()` needs the subscriber to be built on `tracing_subscriber::registry()`,
as above.

## It never takes the app down with it

- Nothing here panics, and nothing returns an error, because of Tidewatch. What could not be
  sent is told to `Options::on_error` (one line on stderr unless you pass one) and is otherwise
  forgotten.
- Nothing here holds the app up. An event, a span, or a count costs a little memory and a lock
  held for a moment. Everything slower happens on a thread of the client's own, so an app
  whose runtime is busy still has its telemetry sent, and the client's own requests are never
  recorded as telemetry. Only `flush()` and `shutdown()` wait on Tidewatch, for at most the
  time one request may take (5 seconds), and only if you `await` them.
- What is waiting to be sent is bounded: 5,000 logs, 5,000 spans, and 2,000 metric series
  (a name with one set of labels). Past that, the newest are dropped and counted, and
  `on_error` is told how many.
- When Tidewatch cannot be reached, or says to try later, what was to be sent is kept and sent
  again with the next send, and `on_error` is told once, not every five seconds until it is
  back. When Tidewatch refuses something outright (a bad token, say), it is dropped and
  `on_error` is told each time.

A process that exits should `await` `shutdown()` first, or what happened in its last seconds
is not sent.

## Where it calls, and as whom

| | In Attune's cluster | Anywhere else |
| - | - | - |
| `TIDEWATCH_URL` | Tidewatch's address inside the cluster. | Its public address. |
| Proves itself with | The token Kubernetes keeps at `/var/run/secrets/tidewatch/token`, once the pod asks for one. Nothing to configure. | `TIDEWATCH_API_KEY`, from the app's secret store. |

[The API's reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md) has both addresses, and how a pod asks for the token.

The token decides the project and environment. What the app sends names only the service
(`Options::from_env("server")`), which copy of it this is (the hostname, which in Kubernetes
is the pod's name), and its version if given.

With `TIDEWATCH_URL` unset, as on a laptop, all of it does nothing, quietly.

## Working on it

The client is written in attunehq/tidewatch, at `clients/rust`, where it is a member of the
workspace. There, `scripts/check` lints it and runs its tests,
`crates/tests/tests/it/client.rs`, which drive it through `tracing` and `metrics` against a
stub Tidewatch and need no database. `scripts/package-client` builds what apps depend on, and
compiles it as an app would, outside the workspace.

That directory has a `clippy.toml` of its own because the client reads the clock and the
environment for itself, which the server's code may not.
