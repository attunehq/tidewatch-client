# Tidewatch Rust client

[`tidewatch.rs`](tidewatch.rs) is a single-file telemetry client that exports your existing `tracing` logs/spans and `metrics` measurements to Tidewatch over OTLP/HTTP JSON.

This crate covers telemetry only; Rust apps declare and report monitors over plain HTTP (see the [API reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md)).

## Installation

Add the tagged dependency from [attunehq/tidewatch-client](https://github.com/attunehq/tidewatch-client) (see [clients/README.md](../README.md) for versioning details):

```toml
tidewatch-client = { git = "https://github.com/attunehq/tidewatch-client", tag = "v0.1.2" }
```

### Matching your `metrics` crate version

A global recorder only captures metrics from the same `metrics` major/minor version. This crate supports both `0.24` and `0.25`, so Cargo resolves to `0.25` by default. If your app uses `metrics` `0.24`, `metrics::set_global_recorder(tidewatch.recorder())` will fail to compile due to duplicate `metrics` versions. Check with `cargo tree -i metrics` and unify them:

```sh
cargo update -p metrics@0.25.1 --precise 0.24.6    # match your app's metrics version
```

## Quick start

```rust
use tidewatch_client as tidewatch;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = tidewatch::Options::from_env("server"); // service name within this project
    let tidewatch = tidewatch::connect(match option_env!("APP_VERSION") {
        Some(version) if !version.is_empty() => options.version(version),
        _ => options,
    });
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .with(tidewatch.layer())
        .init();
    metrics::set_global_recorder(tidewatch.recorder())?;

    serve().await;

    // Flush the last few seconds of buffered telemetry before exit.
    tidewatch.shutdown().await;
    Ok(())
}
```

Once connected, your existing `tracing` and `metrics` calls flow directly to Tidewatch:

| Your code | Sent to Tidewatch |
| --------- | ----------------- |
| `tracing::info!(county = "king", "swept {pages} pages")` | Log record with message, level, fields as attributes, `target`, and current trace/span IDs. |
| `tracing::error!("the county's site is down")` | Log record, and marks the enclosing span as failed with this message. |
| `#[tracing::instrument]`, `info_span!("sweep county")` | Span emitted on close with name, timing, fields as attributes, and parent-child trace nesting. |
| `info_span!("request", otel.name = %route, otel.kind = "server")` | Dynamic span name via `otel.name` and span kind via `otel.kind` (`server` or `client`). Both can be recorded after span creation. |
| `metrics::counter!("jobs.done").increment(1)` | Delta count since the previous flush. |
| `metrics::gauge!("queue.depth").set(12.0)` | Current value at each flush. |
| `metrics::histogram!("request.duration").record(20.1)` | Count, sum, min, max, and ~9%-wide exponential buckets since the previous flush. |

Metric labels (`"queue" => "sweeps"`) become attributes; `metrics::describe_*!` macros set metric units and descriptions.

By default, events and spans below `INFO` are dropped by the Tidewatch layer (override with `Options::min_level`); other `tracing` layers are unaffected. Logs and spans flush every 5 seconds or at 500 buffered records; metrics flush every minute.

## Reporting deploy versions

Passing `.version(...)` sets `service.version`. Tidewatch displays it on the app page, marks charts when a new version first appears, and flags recent deploys on incident pages.

Set it to **the git tag for tagged releases, or the 7-character commit SHA otherwise**—not `CARGO_PKG_VERSION`, which rarely changes between deploys. Pass it at Docker build time so `option_env!` compiles it in:

```sh
version=$(git describe --tags --exact-match 2>/dev/null || git rev-parse --short=7 HEAD)
docker build --build-arg APP_VERSION="$version" .
```

```dockerfile
ARG APP_VERSION=
RUN cargo build --release
```

Local `cargo run` builds without `APP_VERSION` omit `service.version` rather than sending a placeholder.

## Distributed tracing

Propagate traces across services using the W3C `traceparent` header:

```rust
// Outbound request: attach the current span's traceparent.
if let Some(header) = tidewatch::traceparent() {
    request = request.header("traceparent", header);
}

// Inbound request: join the caller's trace via a `traceparent` span field.
let header = request.headers().get("traceparent").and_then(|value| value.to_str().ok());
let span = tracing::info_span!("sweep", traceparent = header.unwrap_or_default());
```

You can also record `traceparent` onto an existing span (`span.record("traceparent", header)`) before recording child work inside it. `tidewatch::traceparent()` requires a subscriber built on `tracing_subscriber::registry()`.

## Safety and reliability

- **Never panics or errors your app:** Export failures go to `Options::on_error` (one line on stderr by default) and are otherwise dropped.
- **Non-blocking:** Recording an event, span, or metric takes a brief lock and minimal memory. All HTTP exports run on a dedicated background thread, keeping telemetry flowing even if your async runtime is saturated and ensuring the client's own HTTP calls aren't recursively traced. Only `flush()` and `shutdown()` wait (up to 5 seconds per request).
- **Bounded memory:** Buffers cap at 5,000 logs, 5,000 spans, and 2,000 metric series. Excess records are dropped and reported to `on_error`.
- **Smart retries:** Transient network errors and 5xx/429 responses retain the batch for the next flush and log to `on_error` once per outage. Permanent rejections (e.g., invalid credentials) drop the batch immediately and report each occurrence.

Always `await` `shutdown()` before process exit so the final few seconds of telemetry aren't lost.

## Configuration

| Setting | In Attune's cluster | Outside the cluster |
| ------- | ------------------- | ------------------- |
| `TIDEWATCH_URL` | In-cluster Service URL | Public URL (`https://tidewatch.tunas.dev`) |
| Authentication | Projected Kubernetes token at `/var/run/secrets/tidewatch/token` (automatic) | `TIDEWATCH_API_KEY` from your secret store |

See the [API reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md) for URLs and the Kubernetes volume snippet.

The token determines your project and environment. The client sets `service.name` (from `Options::from_env`), `service.instance.id` (hostname / pod name), and `service.version` (if configured).

When `TIDEWATCH_URL` is unset (such as on a laptop), the client is a silent no-op.

## Development

Developed in `attunehq/tidewatch` at `clients/rust` as a workspace member:

- `scripts/check` lints and runs `crates/tests/tests/it/client.rs` against a stub server (no database needed).
- `scripts/package-client` builds the standalone published crate and compiles it outside the workspace.

`clients/rust/clippy.toml` overrides workspace lint rules because the client reads the system clock and environment directly.
