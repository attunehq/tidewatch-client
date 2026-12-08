# Tidewatch TypeScript client

[`tidewatch.ts`](tidewatch.ts) is a single-file, zero-dependency client for Node and Bun (using only `fetch`, `node:fs`, `node:async_hooks`, and `node:os`). It handles monitor declarations, heartbeat/check reporting, and OTLP logs, metrics, and traces.

## Installation

Install the tagged release from [attunehq/tidewatch-client](https://github.com/attunehq/tidewatch-client) (see [clients/README.md](../README.md) for versioning details):

```sh
pnpm add github:attunehq/tidewatch-client#v0.1.2    # or bun add / npm install
```

The package ships pre-compiled JavaScript and `.d.ts` types so Node can import it directly from `node_modules`. To upgrade, bump the tag; older versions remain compatible with the versioned `/v1` API.

You can also add a CI step to check whether your installed client matches the server's latest version (see the [API reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md#clients)). Drift opens a quiet `tidewatch-client` incident in Slack that auto-resolves once you update.

## Monitors

```ts
import { connect } from "@attunehq/tidewatch";

const tidewatch = connect({
  manifest: "scraper", // process name within this project
  monitors: [
    {
      key: "run",
      summary: "The scraper has not finished a run. See docs/deploy.md.",
      heartbeat: { schedule: { every_seconds: 60 }, grace_seconds: 1800, max_runtime_seconds: 7200 },
    },
    {
      key: "feed-fresh",
      summary: "A county has not been swept whole in 12 hours.",
      check: { silence: { fails_after_seconds: 900 } },
    },
  ],
});

// Heartbeat: automatically reports start and finish (or fail if the function throws).
await tidewatch.heartbeat("run").run(() => sweepEveryCounty());

// Check: report status directly.
await tidewatch.check("feed-fresh").failing("King County was last swept 13 hours ago");
await tidewatch.check("feed-fresh").ok();
```

`connect` declares all listed monitors on startup and re-declares every 5 minutes. The manifest is authoritative—removing a monitor from the list retires it in Tidewatch. See the [API reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md) for all monitor options.

Monitor keys and types are checked at compile time: `tidewatch.heartbeat("feed-fresh")` and `tidewatch.check("misspelled")` are TypeScript errors.

## Logs, metrics, and traces

The same `connect` instance sends telemetry. Declare metrics alongside monitors for compile-time type checking:

```ts
const tidewatch = connect({
  manifest: "scraper",
  monitors: [/* as above */],
  metrics: [
    { name: "counties.swept", kind: "counter", unit: "{counties}" },
    { name: "queue.depth", kind: "gauge", unit: "{jobs}" },
    { name: "sweep.duration", kind: "histogram", unit: "s", description: "How long one county takes." },
  ],
  resource: { "service.version": version },
});

tidewatch.counter("counties.swept").add(1, { state: "wa" });
tidewatch.gauge("queue.depth").set(queue.length);
tidewatch.histogram("sweep.duration").record(seconds, { state: "wa" });

tidewatch.log.warn("King County answered slowly", { county: "king", seconds: 41 });

// Traces: nested spans and logs propagate automatically across `await`.
const feed = await tidewatch.span("sweep county", async (span) => {
  span.set({ county: "king" });
  return fetch(url, { headers: { traceparent: span.traceparent } });
});

// Server span: join an incoming caller's trace.
await tidewatch.span(`${method} ${route}`, () => handle(request), {
  kind: "server",
  parent: request.headers.get("traceparent") ?? undefined,
});
```

Checks can also read directly from a declared metric so your app doesn't have to report to the check manually:

```ts
{
  key: "queue-deep",
  summary: "The scrape queue has been over 1,000 for ten minutes.",
  check: {
    threshold: { above: 1000 },
    failing_for_seconds: 600,
    silence: { fails_after_seconds: 900 },
    metric: { name: "queue.depth", stat: "max", over_seconds: 300 },
  },
},
```

`tidewatch.check("queue-deep")` is a compile error because Tidewatch evaluates metric-backed checks itself.

Key telemetry details:

- **Deploy version (`service.version`):** Pass the git tag for tagged releases or the 7-character commit SHA (`git rev-parse --short=7 HEAD`) via an env var at build time. Tidewatch shows it on the app page, marks charts when a new version appears, and highlights recent deploys on incident pages. Avoid static `package.json` versions that don't change across deploys.
- **Keep label cardinality low:** Use bounded values like `state`, `route`, or `status`—never user IDs or request IDs.
- **`log` does not write to stdout:** Forward to `tidewatch.log` from your existing logger so local/container logs keep printing as usual.
- **Background batching:** Logs and spans flush every 5 seconds; metrics every minute. Calls never block your app; if Tidewatch is unreachable, buffers hold up to 5,000 logs/spans and drop older overflow.
- **Runtime metrics:** `process.memory.usage` and `process.cpu.time` are exported automatically (pass `runtimeMetrics: false` to disable).
- **Graceful shutdown:** Call `await tidewatch.close()` before exiting to flush buffered telemetry (or `tidewatch.flush()` to flush without closing).

Apps built on Effect don't need this client for telemetry—use Effect's built-in `Otlp.layerJson` exporter directly (see the [API reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md#telemetry)).

## Safety and reliability

- **Never throws on Tidewatch errors:** Failed API calls invoke `onError` (defaulting to `console.warn`) and resolve cleanly.
- **`run()` is transparent:** Starts your job immediately without waiting on Tidewatch, returns your job's return value, and rethrows whatever your job throws.
- **Retries:** Transiently failed monitor reports retry every 5 seconds for up to 1 minute so brief blips don't cause false alerts.

Because of that 1-minute retry window, awaiting a report (or `run()` after your job completes) can block for up to a minute if Tidewatch is down. **On latency-sensitive paths, fire-and-forget with `void`:**

```ts
void tidewatch.check("feed-fresh").ok();
```

Short-lived scripts that exit immediately after finishing should still `await` their final report.

## Configuration

| Setting | In Attune's cluster | Outside the cluster |
| ------- | ------------------- | ------------------- |
| `TIDEWATCH_URL` | In-cluster Service URL | Public URL (`https://tidewatch.tunas.dev`) |
| Authentication | Projected Kubernetes token at `/var/run/secrets/tidewatch/token` (automatic) | `TIDEWATCH_API_KEY` from your secret store |

See the [API reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md) for URLs and the Kubernetes volume snippet.

When `TIDEWATCH_URL` is unset (such as on a laptop), every call is a silent no-op.

## Development

Developed in `attunehq/tidewatch` at `clients/typescript`:

- `scripts/smoke-image` builds the Tidewatch Docker image and runs `tidewatch.test.ts` against it (`scripts/check-client` runs just the client checks).
- `scripts/package-client` builds and validates the published package.
