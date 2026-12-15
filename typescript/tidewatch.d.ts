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
/** When a heartbeat's job is meant to run. */
export type Schedule = {
    readonly every_seconds: number;
} | {
    readonly cron: string;
    readonly timezone?: string;
};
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
export type Stat = "sum" | "rate" | "avg" | "min" | "max" | "total" | "count" | "p50" | "p90" | "p99";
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
    readonly threshold?: {
        readonly above: number;
    } | {
        readonly below: number;
    };
    /** What it means when the reports stop. */
    readonly silence?: {
        readonly fails_after_seconds: number;
    } | {
        readonly recovers_after_seconds: number;
    };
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
export type Monitor = (Described & {
    readonly heartbeat: HeartbeatSettings;
}) | (Described & {
    readonly check: CheckSettings;
});
/** The keys of the heartbeats among some monitors. */
export type HeartbeatKey<M extends readonly Monitor[]> = Extract<M[number], {
    readonly heartbeat: HeartbeatSettings;
}>["key"];
/**
 * The keys of the checks among some monitors that the app reports to: not the ones that
 * read a metric, which Tidewatch reads for itself.
 */
export type CheckKey<M extends readonly Monitor[]> = Exclude<Extract<M[number], {
    readonly check: CheckSettings;
}>, {
    readonly check: {
        readonly metric: MetricSettings;
    };
}>["key"];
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
export type MetricName<X extends readonly Metric[], K extends Metric["kind"]> = Extract<X[number], {
    readonly kind: K;
}>["name"];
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
export interface Options<M extends readonly Monitor[], X extends readonly Metric[] = readonly []> {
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
export declare class TidewatchError extends Error {
    /** What was being done: `declare scraper`, `finish run`. */
    readonly doing: string;
    /** The status Tidewatch answered with, if it answered. */
    readonly status: number | undefined;
    /** Tidewatch's word for the refusal, such as `undeclared`, if it gave one. */
    readonly code: string | undefined;
    constructor(doing: string, message: string, status?: number, code?: string, cause?: unknown);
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
export interface Tidewatch<M extends readonly Monitor[], X extends readonly Metric[] = readonly []> {
    /** A heartbeat this process declared. */
    heartbeat(key: HeartbeatKey<M>): Heartbeat;
    /** A check this process declared. */
    check(key: CheckKey<M>): Check;
    /** A counter this process declared. `add` counts one unless told how many. */
    counter(name: MetricName<X, "counter">): {
        add(value?: number, labels?: Labels): void;
    };
    /** A gauge this process declared. What it was last set to is sent until it is set again. */
    gauge(name: MetricName<X, "gauge">): {
        set(value: number, labels?: Labels): void;
    };
    /** A histogram this process declared. */
    histogram(name: MetricName<X, "histogram">): {
        record(value: number, labels?: Labels): void;
    };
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
/**
 * Declares this process's monitors, now and every few minutes, and gives back what to report
 * on them with. Call it once, as the process starts.
 */
export declare function connect<const M extends readonly Monitor[], const X extends readonly Metric[] = readonly []>(options: Options<M, X>): Tidewatch<M, X>;
export {};
