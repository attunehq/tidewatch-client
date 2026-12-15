/**
 * Tidewatch's client for TypeScript: declare this process's monitors and report on them, and
 * send its logs, metrics, and traces.
 *
 * This one file is the whole client and depends on nothing but `fetch` and three of Node's own
 * modules. It runs on Node and Bun. An app depends on it as `@attunehq/tidewatch`, from the
 * repository attunehq/tidewatch-client (see README.md beside it).
 *
 * Two promises it keeps, because monitoring must never be why an app is down:
 *
 * - **Nothing here throws or rejects** because of Tidewatch. A call that fails (Tidewatch is
 *   down, the network is, the token is wrong) tells `onError` and resolves.
 * - **Nothing here holds the app up unless the app waits for it.** `run` never makes the job
 *   wait on Tidewatch. A report, and a `run` whose job has ended, resolves once Tidewatch has
 *   what it was sent, or once it has given up, which with Tidewatch down takes about a minute:
 *   so on a path that must not wait, do not `await` them, `void` them. A log line, a metric,
 *   and a span are only ever put in memory, and sent a few seconds later in a batch.
 *
 * A report Tidewatch could not take is sent again for about a minute before it is given up,
 * because one lost report can be a false alarm (a run that never "started" looks like a run
 * that is missing) or a missed one (a check that failed, said so once, and was not heard).
 * Telemetry is worth less than that: a batch Tidewatch could not take waits for the next one,
 * and when more piles up than memory should hold, the oldest is dropped and `onError` is told.
 *
 * With no address to call (`TIDEWATCH_URL` unset, as on a laptop) every call does nothing.
 */

import { AsyncLocalStorage } from "node:async_hooks";
import { readFile } from "node:fs/promises";
import { hostname } from "node:os";

/** When a heartbeat's job is meant to run. */
export type Schedule =
  | { readonly every_seconds: number }
  | { readonly cron: string; readonly timezone?: string };

/** A job that should keep happening. Lengths of time are whole seconds. */
export interface HeartbeatSettings {
  readonly schedule: Schedule;
  /** How long past the schedule a run may finish before it counts as missed. */
  readonly grace_seconds: number;
  /** How long a started run may go without finishing. */
  readonly max_runtime_seconds?: number;
  /** How many runs in a row may go wrong before the monitor fails. 1 unless given. */
  readonly failures?: number;
}

/** What a chart shows of a metric's points, and what a check that reads a metric takes. */
export type Stat =
  | "sum"
  | "rate"
  | "avg"
  | "min"
  | "max"
  | "total"
  | "count"
  | "p50"
  | "p90"
  | "p99";

/** A metric for Tidewatch to read a check's number from, once a minute. */
export interface MetricSettings {
  /** The metric's name, as it is sent. */
  readonly name: string;
  /** Only the series one service sends. */
  readonly service?: string;
  /** Only the series with these values for these labels. */
  readonly where?: Readonly<Record<string, string>>;
  /** What to make of the points: one that means something for the metric's kind. */
  readonly stat: Stat;
  /** How far back to read, from 120 seconds to a day. */
  readonly over_seconds: number;
}

/** Something the app judges for itself, or a metric of its own that Tidewatch reads. */
export interface CheckSettings {
  /** How long the check must be failing before the monitor fails. At once unless given. */
  readonly failing_for_seconds?: number;
  /** With this, a report may send only a number. */
  readonly threshold?: { readonly above: number } | { readonly below: number };
  /** What it means when the reports stop. */
  readonly silence?:
    | { readonly fails_after_seconds: number }
    | { readonly recovers_after_seconds: number };
  /**
   * A metric to read the number from, in place of reports. It needs a `threshold`, and
   * nothing then reports to the check: `check(key)` on it is refused.
   */
  readonly metric?: MetricSettings;
  /**
   * Open each incident as a quiet warning, and page only if failures are still arriving
   * this long after it opened. Only with `silence: { recovers_after_seconds }` and
   * `severity: "page"`. Pages at once unless given.
   */
  readonly escalate_after_seconds?: number;
}

interface Described {
  /** Its name within the project and environment. */
  readonly key: string;
  /** What is wrong and where to look, written for the person who gets the alert. */
  readonly summary: string;
  /** A link to what to do about it. */
  readonly runbook?: string;
  /** `notify` (the default) posts quietly. `page` interrupts people. */
  readonly severity?: "notify" | "page";
}

/** A monitor as an app declares it: a heartbeat or a check. */
export type Monitor =
  | (Described & { readonly heartbeat: HeartbeatSettings })
  | (Described & { readonly check: CheckSettings });

/** The keys of the heartbeats among some monitors. */
export type HeartbeatKey<M extends readonly Monitor[]> = Extract<
  M[number],
  { readonly heartbeat: HeartbeatSettings }
>["key"];

/**
 * The keys of the checks among some monitors that the app reports to: not the ones that
 * read a metric, which Tidewatch reads for itself.
 */
export type CheckKey<M extends readonly Monitor[]> = Exclude<
  Extract<M[number], { readonly check: CheckSettings }>,
  { readonly check: { readonly metric: MetricSettings } }
>["key"];

/** A metric this process sends: something it counts, reads, or times. */
export interface Metric {
  /** Its name, the same in every process that sends it: `jobs.done`, `http.duration`. */
  readonly name: string;
  /**
   * What its numbers mean. A `counter` only rises, and is charted as how fast. A `gauge` is
   * where something stands now. A `histogram` is many values (how long each request took),
   * charted as their percentiles.
   */
  readonly kind: "counter" | "gauge" | "histogram";
  /** What it is measured in: `s`, `By` (bytes), or what is counted in braces, `{jobs}`. */
  readonly unit?: string;
  /** What it measures, for the person reading its chart. */
  readonly description?: string;
}

/** The names of the metrics of one kind among some metrics. */
export type MetricName<X extends readonly Metric[], K extends Metric["kind"]> = Extract<
  X[number],
  { readonly kind: K }
>["name"];

/** What tells one series of a metric from another: `{ route: "/feed" }`. Keep the values few. */
export type Labels = Readonly<Record<string, string | number | boolean>>;

/** What a log line or a span carries beside its text. An `Error` is kept as its name, message, and stack. */
export type Fields = Readonly<Record<string, unknown>>;

/** How severe a log line is. */
export type Level = "trace" | "debug" | "info" | "warn" | "error" | "fatal";

/** Writes log lines to Tidewatch. It does not print them: forward to it from the app's own logger. */
export type Log = Readonly<Record<Level, (message: string, fields?: Fields) => void>>;

/** A span while its work runs. */
export interface Span {
  /** Adds fields to the span. */
  set(fields: Fields): void;
  /** What to send as the `traceparent` header of a request made within this span. */
  readonly traceparent: string;
}

export interface SpanOptions {
  /** Fields the span starts with. */
  readonly fields?: Fields;
  /**
   * The `traceparent` header of the request this work answers, so that the span joins the
   * caller's trace. Without it, the span joins the span it runs within, or starts a trace.
   */
  readonly parent?: string | undefined;
  /** `server` for answering a request, `client` for making one. `internal` unless given. */
  readonly kind?: "internal" | "server" | "client" | "producer" | "consumer";
}

export interface Options<
  M extends readonly Monitor[],
  X extends readonly Metric[] = readonly [],
> {
  /** What this process is called among its project's: `scraper`, `worker`. */
  readonly manifest: string;
  /**
   * Every monitor this process owns. Tidewatch makes what it holds for this manifest match:
   * a monitor dropped from this list is retired.
   */
  readonly monitors: M;
  /** Where Tidewatch is. `TIDEWATCH_URL` unless given. With neither, every call does nothing. */
  readonly url?: string;
  /**
   * How this process proves who it is: an API key, or a function that gives the token to send.
   * Unless given (and unless `tokenFile` is): `TIDEWATCH_API_KEY`, or else the token Kubernetes
   * keeps for this pod.
   */
  readonly token?: string | (() => string | Promise<string>);
  /**
   * Where Kubernetes keeps this pod's token for Tidewatch. `TIDEWATCH_TOKEN_FILE` unless
   * given, or else `/var/run/secrets/tidewatch/token`. Read again for each request, because
   * Kubernetes replaces it.
   */
  readonly tokenFile?: string;
  /** Told whenever a call to Tidewatch fails. Logs a warning unless given. */
  readonly onError?: (error: TidewatchError) => void;
  /** How often to declare again, so a Tidewatch that forgot is reminded. 5 minutes unless given. */
  readonly redeclareEveryMs?: number;
  /** How long one request may take. 5 seconds unless given. */
  readonly timeoutMs?: number;
  /**
   * How long to keep sending a report again when Tidewatch cannot be reached or says to try
   * later. A minute unless given. 0 sends each report once.
   */
  readonly retryForMs?: number;
  /** How long to wait before sending a report again. 5 seconds unless given. */
  readonly retryEveryMs?: number;
  /** Every metric this process sends. Only these can be counted, set, or recorded. */
  readonly metrics?: X;
  /** What this process's telemetry is filed under. The manifest's name unless given. */
  readonly service?: string;
  /** More to say of this process with everything it sends: `{ "service.version": "1.4.2" }`. */
  readonly resource?: Labels;
  /** How often log lines and spans are sent. 5 seconds unless given. */
  readonly flushEveryMs?: number;
  /** How often metrics are sent, each time as what happened since the last. A minute unless given. */
  readonly metricsEveryMs?: number;
  /** Whether to send this process's memory and processor use as metrics. Yes unless `false`. */
  readonly runtimeMetrics?: boolean;
}

/** A call to Tidewatch that failed. Given to `onError`, never thrown. */
export class TidewatchError extends Error {
  /** What was being done: `declare scraper`, `finish run`. */
  readonly doing: string;
  /** The status Tidewatch answered with, if it answered. */
  readonly status: number | undefined;
  /** Tidewatch's word for the refusal, such as `undeclared`, if it gave one. */
  readonly code: string | undefined;

  constructor(doing: string, message: string, status?: number, code?: string, cause?: unknown) {
    super(`tidewatch: could not ${doing}: ${message}`, { cause });
    this.name = "TidewatchError";
    this.doing = doing;
    this.status = status;
    this.code = code;
  }
}

/** One heartbeat, to report on. */
export interface Heartbeat {
  /** Says a run began. `run` pairs it with its finish when runs overlap. */
  start(run?: string): Promise<void>;
  /** Says a run finished well. */
  finish(run?: string): Promise<void>;
  /** Says a run went wrong, and how. */
  fail(message: string, run?: string): Promise<void>;
  /**
   * Runs `job` as one run: says it began, then that it finished, or, if it threw, that it
   * failed with the error's message. Gives back what `job` gave, or throws what it threw, once
   * those reports are sent or given up.
   */
  run<T>(job: () => T | Promise<T>): Promise<T>;
}

/** One check, to report on. */
export interface Check {
  /** Says the check is passing. */
  ok(message?: string): Promise<void>;
  /** Says the check is failing, and why. */
  failing(message?: string): Promise<void>;
  /** Sends a number for Tidewatch to hold against the check's declared threshold. */
  value(value: number, message?: string): Promise<void>;
}

/** This process in Tidewatch: its monitors, and its telemetry. */
export interface Tidewatch<
  M extends readonly Monitor[],
  X extends readonly Metric[] = readonly [],
> {
  /** A heartbeat this process declared. */
  heartbeat(key: HeartbeatKey<M>): Heartbeat;
  /** A check this process declared. */
  check(key: CheckKey<M>): Check;
  /** A counter this process declared. `add` counts one unless told how many. */
  counter(name: MetricName<X, "counter">): { add(value?: number, labels?: Labels): void };
  /** A gauge this process declared. What it was last set to is sent until it is set again. */
  gauge(name: MetricName<X, "gauge">): { set(value: number, labels?: Labels): void };
  /** A histogram this process declared. */
  histogram(name: MetricName<X, "histogram">): { record(value: number, labels?: Labels): void };
  /** Writes log lines. A line written within a span says which. */
  readonly log: Log;
  /**
   * Runs `work` as a span: how long it took, and whether it threw. Spans begun within it,
   * and log lines written within it, are part of it. Gives back what `work` gave, or throws
   * what it threw.
   */
  span<T>(name: string, work: (span: Span) => T | Promise<T>, options?: SpanOptions): Promise<T>;
  /** The `traceparent` header for a request made now, when now is within a span. */
  traceparent(): string | undefined;
  /** Sends everything held, now. Resolves when it is sent or has failed. */
  flush(): Promise<void>;
  /** Resolves once the first declaration has been answered, or has failed. For tests. */
  readonly declared: Promise<void>;
  /**
   * Stops declaring again, and sends what telemetry is held. Reports still work. Call it,
   * and wait for it, when the process is stopping.
   */
  close(): Promise<void>;
}

const DEFAULT_TOKEN_FILE = "/var/run/secrets/tidewatch/token";

/** OpenTelemetry's numbers for how severe a line is, and for what kind of span one is. */
const SEVERITY: Record<Level, number> = { trace: 1, debug: 5, info: 9, warn: 13, error: 17, fatal: 21 };
const SPAN_KIND = { internal: 1, server: 2, client: 3, producer: 4, consumer: 5 } as const;

/** The most log lines, spans, or metric points held while they wait to be sent. */
const MOST_HELD = 5_000;
/** The most of them sent in one request. */
const MOST_SENT = 1_000;
/** The most series of metrics (a metric with one set of labels) counted between two sends. */
const MOST_SERIES = 2_000;
/**
 * How fine a histogram's buckets are: each is 2^(1/8), about 9%, wider than the last. So a
 * percentile read from one is within 9% of the truth, whatever the values' size.
 */
const HISTOGRAM_SCALE = 3;

type Signal = "logs" | "metrics" | "traces";
type Json = Record<string, unknown>;

/** Where in a trace the code now running is. */
interface Place {
  readonly traceId: string;
  readonly spanId: string;
}

/** What a histogram has recorded since it was last sent. */
interface Spread {
  count: number;
  sum: number;
  min: number;
  max: number;
  zeros: number;
  readonly positive: Map<number, number>;
  readonly negative: Map<number, number>;
}

/** One series of a metric: the metric, one set of labels, and what it has come to. */
interface Series {
  readonly metric: Metric;
  readonly labels: Labels | undefined;
  /** A counter's rise since the last send, or what a gauge was last set to. */
  value: number;
  /** A histogram's values since the last send. */
  spread?: Spread;
}

/**
 * Declares this process's monitors, now and every few minutes, and gives back what to report
 * on them with. Call it once, as the process starts.
 */
export function connect<
  const M extends readonly Monitor[],
  const X extends readonly Metric[] = readonly [],
>(options: Options<M, X>): Tidewatch<M, X> {
  const onError =
    options.onError ?? ((error: TidewatchError) => console.warn(error.message));
  const base = (options.url ?? process.env["TIDEWATCH_URL"] ?? "").replace(/\/+$/, "");
  const timeoutMs = options.timeoutMs ?? 5_000;
  const retryForMs = options.retryForMs ?? 60_000;
  const retryEveryMs = options.retryEveryMs ?? 5_000;

  // What the caller passed comes before what the environment says.
  const token = async (): Promise<string> => {
    if (typeof options.token === "function") return await options.token();
    const key =
      options.token ?? (options.tokenFile === undefined ? process.env["TIDEWATCH_API_KEY"] : undefined);
    if (key !== undefined && key !== "") return key;
    const file =
      options.tokenFile ?? process.env["TIDEWATCH_TOKEN_FILE"] ?? DEFAULT_TOKEN_FILE;
    return (await readFile(file, "utf8")).trim();
  };

  /** Sends one request. Gives back the failure, if it failed, and never throws. */
  const send = async (
    doing: string,
    method: "PUT" | "POST",
    path: string,
    body: unknown,
    answered?: (answer: unknown) => void,
  ): Promise<TidewatchError | undefined> => {
    if (base === "") return undefined;
    try {
      const response = await fetch(`${base}${path}`, {
        method,
        headers: {
          authorization: `Bearer ${await token()}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (response.ok) {
        if (answered === undefined) await response.body?.cancel();
        else answered(await response.json().catch(() => undefined));
        return undefined;
      }
      const refusal = await refusalOf(response);
      return new TidewatchError(doing, refusal.message, response.status, refusal.code);
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      return new TidewatchError(doing, message, undefined, undefined, cause);
    }
  };

  const declare = async (): Promise<TidewatchError | undefined> =>
    await send(
      `declare ${options.manifest}`,
      "PUT",
      `/v1/manifests/${encodeURIComponent(options.manifest)}`,
      { monitors: options.monitors },
    );

  /**
   * Sends a report, again and again for up to `retryForMs` while the failure is one that
   * trying again may cure. If Tidewatch says the monitor is not declared (it was down when
   * this process started, or was restored from a backup), declares and sends the report again.
   */
  const report = async (doing: string, path: string, body: unknown): Promise<void> => {
    const giveUpAt = performance.now() + retryForMs;
    for (;;) {
      let failure = await send(doing, "POST", path, body);
      if (failure?.code === "undeclared") {
        failure = (await declare()) ?? (await send(doing, "POST", path, body));
      }
      if (failure === undefined) return;
      if (!mayPass(failure) || performance.now() + retryEveryMs > giveUpAt) {
        onError(failure);
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, retryEveryMs));
    }
  };

  const declareAndSay = async (): Promise<void> => {
    const failure = await declare();
    if (failure !== undefined) onError(failure);
  };
  const declared = declareAndSay();
  const again = setInterval(() => void declareAndSay(), options.redeclareEveryMs ?? 5 * 60_000);
  // Declaring again must not keep a process alive that is otherwise done.
  again.unref();

  // Telemetry. Everything below only puts records in memory; `ship` sends them.

  const held: Record<Signal, Json[]> = { logs: [], metrics: [], traces: [] };
  const dropped: Record<Signal, number> = { logs: 0, metrics: 0, traces: 0 };
  const resource = {
    attributes: attributes({
      "service.name": options.service ?? options.manifest,
      "host.name": hostname(),
      "process.pid": process.pid,
      ...options.resource,
    }),
  };

  /** Holds a record to be sent, dropping the oldest when too many are held. */
  const hold = (signal: Signal, record: Json): void => {
    if (base === "") return;
    const records = held[signal];
    records.push(record);
    if (records.length > MOST_HELD) {
      records.shift();
      dropped[signal] += 1;
    }
  };

  /** Sends one batch of one signal. Gives back whether there may be more to send. */
  const ship = async (signal: Signal): Promise<boolean> => {
    const lost = dropped[signal];
    if (lost > 0) {
      dropped[signal] = 0;
      onError(
        new TidewatchError(
          `send ${signal}`,
          `${lost} were dropped: more were written than could be sent`,
        ),
      );
    }
    const records = held[signal].splice(0, MOST_SENT);
    if (records.length === 0) return false;
    const scope = { name: "tidewatch.ts" };
    const body =
      signal === "logs"
        ? { resourceLogs: [{ resource, scopeLogs: [{ scope, logRecords: records }] }] }
        : signal === "traces"
          ? { resourceSpans: [{ resource, scopeSpans: [{ scope, spans: records }] }] }
          : { resourceMetrics: [{ resource, scopeMetrics: [{ scope, metrics: records }] }] };
    const failure = await send(`send ${signal}`, "POST", `/v1/${signal}`, body, (answer) => {
      // Tidewatch took the batch but not all of it, and says why.
      const partial = isRecord(answer) ? answer["partialSuccess"] : undefined;
      const message = isRecord(partial) ? partial["errorMessage"] : undefined;
      if (typeof message === "string" && message !== "") {
        onError(new TidewatchError(`send ${signal}`, message, 200, "partial"));
      }
    });
    if (failure === undefined) return held[signal].length > 0;
    onError(failure);
    if (mayPass(failure)) {
      // Kept for the next send, ahead of what has been written since.
      held[signal].unshift(...records);
      const over = held[signal].length - MOST_HELD;
      if (over > 0) {
        held[signal].splice(0, over);
        dropped[signal] += over;
      }
    }
    return false;
  };

  // Metrics are added up here between sends, and sent as what happened since the last.
  const series = new Map<string, Series>();
  const declaredMetrics = new Map<string, Metric>(
    (options.metrics ?? []).map((metric) => [metric.name, metric]),
  );
  let processor = process.cpuUsage();

  /** The series of a metric with some labels, made if it is new and there is room. */
  const seriesOf = (metric: Metric, labels: Labels | undefined): Series | undefined => {
    if (base === "") return undefined;
    const key =
      labels === undefined
        ? metric.name
        : `${metric.name}\0${JSON.stringify(Object.entries(labels).sort(([a], [b]) => (a < b ? -1 : 1)))}`;
    let one = series.get(key);
    if (one === undefined) {
      if (series.size >= MOST_SERIES) {
        dropped.metrics += 1;
        return undefined;
      }
      one = { metric, labels, value: 0 };
      series.set(key, one);
    }
    return one;
  };

  /** Turns what the metrics have come to since the last send into points, held to be sent. */
  const collect = (): void => {
    if (base === "") return;
    if (options.runtimeMetrics !== false) {
      const memory = seriesOf(
        { name: "process.memory.usage", kind: "gauge", unit: "By", description: "Memory this process holds." },
        undefined,
      );
      if (memory !== undefined) memory.value = process.memoryUsage.rss();
      const used = process.cpuUsage(processor);
      processor = process.cpuUsage();
      const time = seriesOf(
        { name: "process.cpu.time", kind: "counter", unit: "s", description: "Processor time this process used." },
        undefined,
      );
      if (time !== undefined) time.value += (used.user + used.system) / 1e6;
    }
    const timeUnixNano = `${Date.now()}000000`;
    for (const [key, one] of series) {
      const { name, kind, unit = "", description = "" } = one.metric;
      const point: Json = { timeUnixNano, attributes: attributes(one.labels ?? {}) };
      if (kind === "gauge") {
        hold("metrics", { name, unit, description, gauge: { dataPoints: [{ ...point, asDouble: one.value }] } });
        continue;
      }
      // A counter or histogram is sent as its rise since the last send, and starts over.
      series.delete(key);
      if (kind === "counter") {
        const sum = { aggregationTemporality: 1, isMonotonic: true, dataPoints: [{ ...point, asDouble: one.value }] };
        hold("metrics", { name, unit, description, sum });
      } else if (one.spread !== undefined) {
        const { count, sum, min, max, zeros, positive, negative } = one.spread;
        const exponentialHistogram = {
          aggregationTemporality: 1,
          dataPoints: [
            {
              ...point,
              count,
              sum,
              min,
              max,
              scale: HISTOGRAM_SCALE,
              zeroCount: zeros,
              positive: buckets(positive),
              negative: buckets(negative),
            },
          ],
        };
        hold("metrics", { name, unit, description, exponentialHistogram });
      }
    }
  };

  /** One send at a time: a flush asked for during another waits its turn. */
  let sending: Promise<void> = Promise.resolve();
  const shipping = (signals: readonly Signal[], whole: boolean): Promise<void> => {
    sending = sending.then(async () => {
      for (const signal of signals) {
        while ((await ship(signal)) && whole);
      }
    });
    return sending;
  };
  const flush = (): Promise<void> => {
    collect();
    return shipping(["logs", "traces", "metrics"], true);
  };
  const often = setInterval(() => void shipping(["logs", "traces"], false), options.flushEveryMs ?? 5_000);
  const seldom = setInterval(() => {
    collect();
    void shipping(["metrics"], false);
  }, options.metricsEveryMs ?? 60_000);
  // Neither keeps a process alive that is otherwise done.
  often.unref();
  seldom.unref();

  const places = new AsyncLocalStorage<Place>();
  const traceparentOf = (place: Place): string => `00-${place.traceId}-${place.spanId}-01`;

  const metricNamed = (name: string, kind: Metric["kind"]): Metric =>
    declaredMetrics.get(name) ?? { name, kind };

  const write = (level: Level, message: string, fields?: Fields): void => {
    const place = places.getStore();
    hold("logs", {
      timeUnixNano: `${Date.now()}000000`,
      severityNumber: SEVERITY[level],
      severityText: level.toUpperCase(),
      body: { stringValue: message },
      attributes: attributes(fields ?? {}),
      ...(place === undefined ? {} : { traceId: place.traceId, spanId: place.spanId }),
    });
  };

  return {
    declared,
    close: async () => {
      clearInterval(again);
      clearInterval(often);
      clearInterval(seldom);
      await flush();
    },
    flush,
    counter: (name) => {
      const metric = metricNamed(name, "counter");
      return {
        add: (value = 1, labels) => {
          const one = seriesOf(metric, labels);
          if (one !== undefined && Number.isFinite(value) && value > 0) one.value += value;
        },
      };
    },
    gauge: (name) => {
      const metric = metricNamed(name, "gauge");
      return {
        set: (value, labels) => {
          const one = seriesOf(metric, labels);
          if (one !== undefined && Number.isFinite(value)) one.value = value;
        },
      };
    },
    histogram: (name) => {
      const metric = metricNamed(name, "histogram");
      return {
        record: (value, labels) => {
          const one = seriesOf(metric, labels);
          if (one === undefined || !Number.isFinite(value)) return;
          one.spread ??= {
            count: 0,
            sum: 0,
            min: value,
            max: value,
            zeros: 0,
            positive: new Map(),
            negative: new Map(),
          };
          const spread = one.spread;
          spread.count += 1;
          spread.sum += value;
          spread.min = Math.min(spread.min, value);
          spread.max = Math.max(spread.max, value);
          if (value === 0) {
            spread.zeros += 1;
          } else {
            // The bucket whose upper edge is the first power of the base at or above the value.
            const index = Math.ceil(Math.log2(Math.abs(value)) * 2 ** HISTOGRAM_SCALE) - 1;
            const side = value > 0 ? spread.positive : spread.negative;
            side.set(index, (side.get(index) ?? 0) + 1);
          }
        },
      };
    },
    log: {
      trace: (message, fields) => write("trace", message, fields),
      debug: (message, fields) => write("debug", message, fields),
      info: (message, fields) => write("info", message, fields),
      warn: (message, fields) => write("warn", message, fields),
      error: (message, fields) => write("error", message, fields),
      fatal: (message, fields) => write("fatal", message, fields),
    },
    traceparent: () => {
      const place = places.getStore();
      return place === undefined ? undefined : traceparentOf(place);
    },
    span: async (name, work, spanOptions = {}) => {
      const caller = /^[0-9a-f]{2}-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$/.exec(spanOptions.parent ?? "");
      const within: Place | undefined =
        caller?.[1] !== undefined && caller[2] !== undefined
          ? { traceId: caller[1], spanId: caller[2] }
          : places.getStore();
      const place: Place = { traceId: within?.traceId ?? hex(16), spanId: hex(8) };
      const fields: Record<string, unknown> = { ...spanOptions.fields };
      const beganAt = Date.now();
      const began = performance.now();
      /** Holds the span, ended now. `error` is what its work threw, if it threw. */
      const end = (failed: boolean, error?: unknown): void => {
        const start = BigInt(beganAt) * 1_000_000n;
        const took = BigInt(Math.max(0, Math.round((performance.now() - began) * 1e6)));
        if (failed) {
          fields["exception.type"] = error instanceof Error ? error.name : typeof error;
          fields["exception.message"] = error instanceof Error ? error.message : String(error);
        }
        hold("traces", {
          traceId: place.traceId,
          spanId: place.spanId,
          ...(within === undefined ? {} : { parentSpanId: within.spanId }),
          name,
          kind: SPAN_KIND[spanOptions.kind ?? "internal"],
          startTimeUnixNano: start.toString(),
          endTimeUnixNano: (start + took).toString(),
          attributes: attributes(fields),
          status: failed ? { code: 2, message: String(fields["exception.message"]) } : {},
        });
      };
      const span: Span = {
        set: (more) => void Object.assign(fields, more),
        traceparent: traceparentOf(place),
      };
      try {
        const result = await places.run(place, () => work(span));
        end(false);
        return result;
      } catch (error) {
        end(true, error);
        throw error;
      }
    },
    heartbeat: (key) => {
      const path = `/v1/heartbeats/${encodeURIComponent(key)}`;
      const start = (run?: string) => report(`start ${key}`, `${path}/start`, { run });
      const finish = (run?: string) => report(`finish ${key}`, `${path}/finish`, { run });
      const fail = (message: string, run?: string) =>
        report(`fail ${key}`, `${path}/fail`, { run, message });
      return {
        start,
        finish,
        fail,
        run: async (job) => {
          const run = crypto.randomUUID();
          // Not awaited before the job: the job never waits on Tidewatch. Awaited after it,
          // so that the start reaches Tidewatch before the finish does.
          const started = start(run);
          try {
            const result = await job();
            await started;
            await finish(run);
            return result;
          } catch (error) {
            await started;
            await fail(error instanceof Error ? error.message : String(error), run);
            throw error;
          }
        },
      };
    },
    check: (key) => {
      const path = `/v1/checks/${encodeURIComponent(key)}`;
      return {
        ok: (message) => report(`report ${key}`, path, { status: "ok", message }),
        failing: (message) => report(`report ${key}`, path, { status: "failing", message }),
        value: (value, message) => report(`report ${key}`, path, { value, message }),
      };
    },
  };
}

/**
 * Whether the same request might succeed later: Tidewatch was not reached at all, or it (or
 * something in front of it) said it could not answer just now. A refusal of the request
 * itself (a bad token, a wrong kind of monitor) will be refused again.
 */
function mayPass(failure: TidewatchError): boolean {
  return failure.status === undefined || failure.status === 429 || failure.status >= 500;
}

/** What Tidewatch said when it refused, or the best that can be made of what it sent. */
async function refusalOf(response: Response): Promise<{ message: string; code?: string }> {
  const text = await response.text();
  try {
    const body: unknown = JSON.parse(text);
    if (typeof body === "object" && body !== null && "error" in body) {
      const error = body.error;
      if (typeof error === "object" && error !== null) {
        const message =
          "message" in error && typeof error.message === "string" ? error.message : text;
        return "code" in error && typeof error.code === "string"
          ? { message, code: error.code }
          : { message };
      }
    }
  } catch {
    // Not JSON: a load balancer's page, say.
  }
  return { message: `HTTP ${response.status}: ${text.slice(0, 200)}` };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

/** Random bytes, as hex: a trace's id is 16 of them, and a span's is 8. */
function hex(bytes: number): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(bytes)), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
}

/** A histogram's buckets as OpenTelemetry sends them: the first one's index, and each count from there. */
function buckets(counts: ReadonlyMap<number, number>): { offset: number; bucketCounts: number[] } {
  if (counts.size === 0) return { offset: 0, bucketCounts: [] };
  const first = Math.min(...counts.keys());
  const last = Math.max(...counts.keys());
  const bucketCounts = Array.from({ length: last - first + 1 }, (_, at) => counts.get(first + at) ?? 0);
  return { offset: first, bucketCounts };
}

/** Fields as OpenTelemetry sends them. One with nothing to say is left out. */
function attributes(fields: Fields): Json[] {
  return Object.entries(fields).flatMap(([key, field]) => {
    const value = anyValue(field, 0);
    return value === undefined ? [] : [{ key, value }];
  });
}

/** One value as OpenTelemetry sends it. Nested more than a few deep, it is sent as JSON text. */
function anyValue(value: unknown, depth: number): Json | undefined {
  switch (typeof value) {
    case "string":
      return { stringValue: value };
    case "boolean":
      return { boolValue: value };
    case "number":
      if (Number.isSafeInteger(value)) return { intValue: value };
      // JSON has no way to write NaN or infinity as a number.
      return Number.isFinite(value) ? { doubleValue: value } : { stringValue: String(value) };
    case "bigint":
      return { stringValue: value.toString() };
    case "object":
      break;
    default:
      return undefined;
  }
  if (value === null) return undefined;
  if (value instanceof Date) return { stringValue: value.toISOString() };
  if (value instanceof Error) {
    return anyValue({ name: value.name, message: value.message, stack: value.stack }, depth);
  }
  if (depth >= 4) {
    try {
      return { stringValue: JSON.stringify(value) };
    } catch {
      return { stringValue: String(value) };
    }
  }
  if (Array.isArray(value)) {
    const values = value.flatMap((one) => anyValue(one, depth + 1) ?? []);
    return { arrayValue: { values } };
  }
  return { kvlistValue: { values: attributesWithin(value, depth + 1) } };
}

function attributesWithin(value: object, depth: number): Json[] {
  return Object.entries(value).flatMap(([key, field]) => {
    const inner = anyValue(field, depth);
    return inner === undefined ? [] : [{ key, value: inner }];
  });
}
