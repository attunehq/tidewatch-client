# Tidewatch's client for TypeScript

[`tidewatch.ts`](tidewatch.ts) is the whole client: one file, with no dependencies beyond
`fetch` and three of Node's own modules (`node:fs`, `node:async_hooks`, and
`node:os`), for Node and Bun. It declares and reports on monitors, and sends logs, metrics,
and traces.

**To use it, depend on it**, from the public repository
[attunehq/tidewatch-client](https://github.com/attunehq/tidewatch-client), by version
([the README above this one](../README.md) says how versions work):

```sh
pnpm add github:attunehq/tidewatch-client#v0.1.1    # or bun add, or npm install
```

It arrives built, as JavaScript with its types, so it runs from `node_modules` on Node, which
will not run TypeScript there. To take a newer version, change the tag. An old one keeps
working: the https://github.com/attunehq/tidewatch/blob/main/docs/api.md it speaks is plain and versioned (`/v1`).

Let your CI ask Tidewatch whether the version it has is still the one Tidewatch ships:
[the https://github.com/attunehq/tidewatch/blob/main/docs/api.md's reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md#clients) has the step. When the client changes, that shows in Slack
as a quiet incident named `tidewatch-client`, which closes once the app moves to the new
version.

## Declare, then report

```ts
import { connect } from "@attunehq/tidewatch";

const tidewatch = connect({
  manifest: "scraper", // this process, among its project's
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

// A job that should keep happening. Its start, and its finish or failure, are reported.
await tidewatch.heartbeat("run").run(() => sweepEveryCounty());

// Something the app judges for itself.
await tidewatch.check("feed-fresh").failing("King County was last swept 13 hours ago");
await tidewatch.check("feed-fresh").ok();
```

`connect` declares the monitors as the process starts, and again every five minutes. The list
is everything this process owns: remove a monitor from it and Tidewatch retires it.
[The API's reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md) says what each setting means.

The keys are checked as you type: `tidewatch.heartbeat("feed-fresh")` and
`tidewatch.check("misspelled")` do not compile.

## Logs, metrics, and traces

The same `connect` sends telemetry. Metrics are declared beside the monitors, and like them
are checked as you type:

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

// A span: how long the work took, and whether it threw. Spans and log lines within it are
// part of it, across every `await`.
const feed = await tidewatch.span("sweep county", async (span) => {
  span.set({ county: "king" });
  return fetch(url, { headers: { traceparent: span.traceparent } });
});

// Answering a request: join the caller's trace.
await tidewatch.span(`${method} ${route}`, () => handle(request), {
  kind: "server",
  parent: request.headers.get("traceparent") ?? undefined,
});
```

A check can read one of those metrics, so that nothing has to report to it. Tidewatch reads
the number once a minute and holds it against the threshold:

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

`tidewatch.check("queue-deep")` does not compile: there is nothing for the app to say.

- **`service.version` is which build is running**: the tag the build was made for, if a
  tagged release built it, and otherwise the short SHA of its commit
  (`git rev-parse --short=7 HEAD`), given to the process by whatever builds it, in an
  environment variable, say. Tidewatch shows it beside the service on its app's page, marks
  the page's charts where a version first sent, and lists, on an incident's page, a version
  that arrived as the trouble began. `package.json`'s version is usually the same from one
  deploy to the next, and then nothing is marked and nothing listed.
- **Labels** tell one series of a metric from another. Keep their values few: a state, a
  route, a status. Never an id.
- **`log` does not print.** It sends to Tidewatch only, so forward to it from the logger the
  app already has, and keep printing as before.
- **Sent in the background.** Log lines and spans go every five seconds, metrics every
  minute. Nothing here waits on Tidewatch, and when it cannot be reached the newest 5,000 of
  each are held and the rest dropped.
- **The process's memory and processor use** (`process.memory.usage`, `process.cpu.time`)
  are sent with no code. `runtimeMetrics: false` turns that off.
- **`await tidewatch.close()` as the process stops**, or what is held dies with it.
  `tidewatch.flush()` sends what is held without stopping.

An app on Effect needs none of this for telemetry: Effect's own exporter sends its logger,
spans, and metrics to Tidewatch ([the API's reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md#telemetry)).

## It never takes the app down with it

- Nothing here throws or rejects because of Tidewatch. A call that fails is given to `onError`
  (a `console.warn` unless you pass one), and resolves.
- `run` starts your job without waiting to hear back, gives back what your job gave, and throws
  what it threw. A job wrapped in `run` behaves as it did unwrapped.
- A report that Tidewatch cannot take just now is sent again every five seconds for a minute
  before it is given up. One lost report can be a false alarm or a missed one, so it is worth
  the minute.

That last one means an awaited report, and a `run` after its job has ended, can take a minute
to resolve while Tidewatch is down. **On a path that must not wait, do not `await` them: `void`
them.** They are sent just the same.

```ts
void tidewatch.check("feed-fresh").ok();
```

A script that exits when its job is done should `await`, or its last report dies with it.

## Where it calls, and as whom

| | In Attune's cluster | Anywhere else |
| - | - | - |
| `TIDEWATCH_URL` | Tidewatch's address inside the cluster. | Its public address. |
| Proves itself with | The token Kubernetes keeps at `/var/run/secrets/tidewatch/token`, once the pod asks for one. Nothing to configure. | `TIDEWATCH_API_KEY`, from the app's secret store. |

[The API's reference](https://github.com/attunehq/tidewatch/blob/main/docs/api.md) has both addresses, and how a pod asks for the token.

With `TIDEWATCH_URL` unset, as on a laptop, every call does nothing, quietly.

## Working on it

The client is written in attunehq/tidewatch, at `clients/typescript`. There,
`scripts/smoke-image` runs `tidewatch.test.ts` against a real Tidewatch built from that
repository, and `scripts/check-client` is the part of that which checks the client.
`scripts/package-client` builds what apps depend on.
