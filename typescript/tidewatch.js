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
/** A call to Tidewatch that failed. Given to `onError`, never thrown. */
export class TidewatchError extends Error {
    /** What was being done: `declare scraper`, `finish run`. */
    doing;
    /** The status Tidewatch answered with, if it answered. */
    status;
    /** Tidewatch's word for the refusal, such as `undeclared`, if it gave one. */
    code;
    constructor(doing, message, status, code, cause) {
        super(`tidewatch: could not ${doing}: ${message}`, { cause });
        this.name = "TidewatchError";
        this.doing = doing;
        this.status = status;
        this.code = code;
    }
}
const DEFAULT_TOKEN_FILE = "/var/run/secrets/tidewatch/token";
/** OpenTelemetry's numbers for how severe a line is, and for what kind of span one is. */
const SEVERITY = { trace: 1, debug: 5, info: 9, warn: 13, error: 17, fatal: 21 };
const SPAN_KIND = { internal: 1, server: 2, client: 3, producer: 4, consumer: 5 };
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
/**
 * Declares this process's monitors, now and every few minutes, and gives back what to report
 * on them with. Call it once, as the process starts.
 */
export function connect(options) {
    const onError = options.onError ?? ((error) => console.warn(error.message));
    const base = (options.url ?? process.env["TIDEWATCH_URL"] ?? "").replace(/\/+$/, "");
    const timeoutMs = options.timeoutMs ?? 5_000;
    const retryForMs = options.retryForMs ?? 60_000;
    const retryEveryMs = options.retryEveryMs ?? 5_000;
    // What the caller passed comes before what the environment says.
    const token = async () => {
        if (typeof options.token === "function")
            return await options.token();
        const key = options.token ?? (options.tokenFile === undefined ? process.env["TIDEWATCH_API_KEY"] : undefined);
        if (key !== undefined && key !== "")
            return key;
        const file = options.tokenFile ?? process.env["TIDEWATCH_TOKEN_FILE"] ?? DEFAULT_TOKEN_FILE;
        return (await readFile(file, "utf8")).trim();
    };
    /** Sends one request. Gives back the failure, if it failed, and never throws. */
    const send = async (doing, method, path, body, answered) => {
        if (base === "")
            return undefined;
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
                if (answered === undefined)
                    await response.body?.cancel();
                else
                    answered(await response.json().catch(() => undefined));
                return undefined;
            }
            const refusal = await refusalOf(response);
            return new TidewatchError(doing, refusal.message, response.status, refusal.code);
        }
        catch (cause) {
            const message = cause instanceof Error ? cause.message : String(cause);
            return new TidewatchError(doing, message, undefined, undefined, cause);
        }
    };
    const declare = async () => await send(`declare ${options.manifest}`, "PUT", `/v1/manifests/${encodeURIComponent(options.manifest)}`, { monitors: options.monitors });
    /**
     * Sends a report, again and again for up to `retryForMs` while the failure is one that
     * trying again may cure. If Tidewatch says the monitor is not declared (it was down when
     * this process started, or was restored from a backup), declares and sends the report again.
     */
    const report = async (doing, path, body) => {
        const giveUpAt = performance.now() + retryForMs;
        for (;;) {
            let failure = await send(doing, "POST", path, body);
            if (failure?.code === "undeclared") {
                failure = (await declare()) ?? (await send(doing, "POST", path, body));
            }
            if (failure === undefined)
                return;
            if (!mayPass(failure) || performance.now() + retryEveryMs > giveUpAt) {
                onError(failure);
                return;
            }
            await new Promise((resolve) => setTimeout(resolve, retryEveryMs));
        }
    };
    const declareAndSay = async () => {
        const failure = await declare();
        if (failure !== undefined)
            onError(failure);
    };
    const declared = declareAndSay();
    const again = setInterval(() => void declareAndSay(), options.redeclareEveryMs ?? 5 * 60_000);
    // Declaring again must not keep a process alive that is otherwise done.
    again.unref();
    // Telemetry. Everything below only puts records in memory; `ship` sends them.
    const held = { logs: [], metrics: [], traces: [] };
    const dropped = { logs: 0, metrics: 0, traces: 0 };
    const resource = {
        attributes: attributes({
            "service.name": options.service ?? options.manifest,
            "host.name": hostname(),
            "process.pid": process.pid,
            ...options.resource,
        }),
    };
    /** Holds a record to be sent, dropping the oldest when too many are held. */
    const hold = (signal, record) => {
        if (base === "")
            return;
        const records = held[signal];
        records.push(record);
        if (records.length > MOST_HELD) {
            records.shift();
            dropped[signal] += 1;
        }
    };
    /** Sends one batch of one signal. Gives back whether there may be more to send. */
    const ship = async (signal) => {
        const lost = dropped[signal];
        if (lost > 0) {
            dropped[signal] = 0;
            onError(new TidewatchError(`send ${signal}`, `${lost} were dropped: more were written than could be sent`));
        }
        const records = held[signal].splice(0, MOST_SENT);
        if (records.length === 0)
            return false;
        const scope = { name: "tidewatch.ts" };
        const body = signal === "logs"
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
        if (failure === undefined)
            return held[signal].length > 0;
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
    const series = new Map();
    const declaredMetrics = new Map((options.metrics ?? []).map((metric) => [metric.name, metric]));
    let processor = process.cpuUsage();
    /** The series of a metric with some labels, made if it is new and there is room. */
    const seriesOf = (metric, labels) => {
        if (base === "")
            return undefined;
        const key = labels === undefined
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
    const collect = () => {
        if (base === "")
            return;
        if (options.runtimeMetrics !== false) {
            const memory = seriesOf({ name: "process.memory.usage", kind: "gauge", unit: "By", description: "Memory this process holds." }, undefined);
            if (memory !== undefined)
                memory.value = process.memoryUsage.rss();
            const used = process.cpuUsage(processor);
            processor = process.cpuUsage();
            const time = seriesOf({ name: "process.cpu.time", kind: "counter", unit: "s", description: "Processor time this process used." }, undefined);
            if (time !== undefined)
                time.value += (used.user + used.system) / 1e6;
        }
        const timeUnixNano = `${Date.now()}000000`;
        for (const [key, one] of series) {
            const { name, kind, unit = "", description = "" } = one.metric;
            const point = { timeUnixNano, attributes: attributes(one.labels ?? {}) };
            if (kind === "gauge") {
                hold("metrics", { name, unit, description, gauge: { dataPoints: [{ ...point, asDouble: one.value }] } });
                continue;
            }
            // A counter or histogram is sent as its rise since the last send, and starts over.
            series.delete(key);
            if (kind === "counter") {
                const sum = { aggregationTemporality: 1, isMonotonic: true, dataPoints: [{ ...point, asDouble: one.value }] };
                hold("metrics", { name, unit, description, sum });
            }
            else if (one.spread !== undefined) {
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
    let sending = Promise.resolve();
    const shipping = (signals, whole) => {
        sending = sending.then(async () => {
            for (const signal of signals) {
                while ((await ship(signal)) && whole)
                    ;
            }
        });
        return sending;
    };
    const flush = () => {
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
    const places = new AsyncLocalStorage();
    const traceparentOf = (place) => `00-${place.traceId}-${place.spanId}-01`;
    const metricNamed = (name, kind) => declaredMetrics.get(name) ?? { name, kind };
    const write = (level, message, fields) => {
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
                    if (one !== undefined && Number.isFinite(value) && value > 0)
                        one.value += value;
                },
            };
        },
        gauge: (name) => {
            const metric = metricNamed(name, "gauge");
            return {
                set: (value, labels) => {
                    const one = seriesOf(metric, labels);
                    if (one !== undefined && Number.isFinite(value))
                        one.value = value;
                },
            };
        },
        histogram: (name) => {
            const metric = metricNamed(name, "histogram");
            return {
                record: (value, labels) => {
                    const one = seriesOf(metric, labels);
                    if (one === undefined || !Number.isFinite(value))
                        return;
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
                    }
                    else {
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
            const within = caller?.[1] !== undefined && caller[2] !== undefined
                ? { traceId: caller[1], spanId: caller[2] }
                : places.getStore();
            const place = { traceId: within?.traceId ?? hex(16), spanId: hex(8) };
            const fields = { ...spanOptions.fields };
            const beganAt = Date.now();
            const began = performance.now();
            /** Holds the span, ended now. `error` is what its work threw, if it threw. */
            const end = (failed, error) => {
                const start = BigInt(beganAt) * 1000000n;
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
            const span = {
                set: (more) => void Object.assign(fields, more),
                traceparent: traceparentOf(place),
            };
            try {
                const result = await places.run(place, () => work(span));
                end(false);
                return result;
            }
            catch (error) {
                end(true, error);
                throw error;
            }
        },
        heartbeat: (key) => {
            const path = `/v1/heartbeats/${encodeURIComponent(key)}`;
            const start = (run) => report(`start ${key}`, `${path}/start`, { run });
            const finish = (run) => report(`finish ${key}`, `${path}/finish`, { run });
            const fail = (message, run) => report(`fail ${key}`, `${path}/fail`, { run, message });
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
                    }
                    catch (error) {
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
function mayPass(failure) {
    return failure.status === undefined || failure.status === 429 || failure.status >= 500;
}
/** What Tidewatch said when it refused, or the best that can be made of what it sent. */
async function refusalOf(response) {
    const text = await response.text();
    try {
        const body = JSON.parse(text);
        if (typeof body === "object" && body !== null && "error" in body) {
            const error = body.error;
            if (typeof error === "object" && error !== null) {
                const message = "message" in error && typeof error.message === "string" ? error.message : text;
                return "code" in error && typeof error.code === "string"
                    ? { message, code: error.code }
                    : { message };
            }
        }
    }
    catch {
        // Not JSON: a load balancer's page, say.
    }
    return { message: `HTTP ${response.status}: ${text.slice(0, 200)}` };
}
function isRecord(value) {
    return typeof value === "object" && value !== null;
}
/** Random bytes, as hex: a trace's id is 16 of them, and a span's is 8. */
function hex(bytes) {
    return Array.from(crypto.getRandomValues(new Uint8Array(bytes)), (byte) => byte.toString(16).padStart(2, "0")).join("");
}
/** A histogram's buckets as OpenTelemetry sends them: the first one's index, and each count from there. */
function buckets(counts) {
    if (counts.size === 0)
        return { offset: 0, bucketCounts: [] };
    const first = Math.min(...counts.keys());
    const last = Math.max(...counts.keys());
    const bucketCounts = Array.from({ length: last - first + 1 }, (_, at) => counts.get(first + at) ?? 0);
    return { offset: first, bucketCounts };
}
/** Fields as OpenTelemetry sends them. One with nothing to say is left out. */
function attributes(fields) {
    return Object.entries(fields).flatMap(([key, field]) => {
        const value = anyValue(field, 0);
        return value === undefined ? [] : [{ key, value }];
    });
}
/** One value as OpenTelemetry sends it. Nested more than a few deep, it is sent as JSON text. */
function anyValue(value, depth) {
    switch (typeof value) {
        case "string":
            return { stringValue: value };
        case "boolean":
            return { boolValue: value };
        case "number":
            if (Number.isSafeInteger(value))
                return { intValue: value };
            // JSON has no way to write NaN or infinity as a number.
            return Number.isFinite(value) ? { doubleValue: value } : { stringValue: String(value) };
        case "bigint":
            return { stringValue: value.toString() };
        case "object":
            break;
        default:
            return undefined;
    }
    if (value === null)
        return undefined;
    if (value instanceof Date)
        return { stringValue: value.toISOString() };
    if (value instanceof Error) {
        return anyValue({ name: value.name, message: value.message, stack: value.stack }, depth);
    }
    if (depth >= 4) {
        try {
            return { stringValue: JSON.stringify(value) };
        }
        catch {
            return { stringValue: String(value) };
        }
    }
    if (Array.isArray(value)) {
        const values = value.flatMap((one) => anyValue(one, depth + 1) ?? []);
        return { arrayValue: { values } };
    }
    return { kvlistValue: { values: attributesWithin(value, depth + 1) } };
}
function attributesWithin(value, depth) {
    return Object.entries(value).flatMap(([key, field]) => {
        const inner = anyValue(field, depth);
        return inner === undefined ? [] : [{ key, value: inner }];
    });
}
