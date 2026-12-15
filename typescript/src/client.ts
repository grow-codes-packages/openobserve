// Service-owned: the OpenObserve client (API.md §1) and its service modules.

import {
  CancelledError,
  type HealthStatus,
  HttpTransport,
  type TransportOptions,
  UnsupportedError,
  healthStatus,
  probeHealth,
} from "./core/index.js";
import { BatchingLogClient, type BatchingLogClientOptions } from "./logging/index.js";
import { OpenObserveConfig, type OpenObserveConfigOptions } from "./config.js";
import { type CallOptions, type ClientContext, obj, orgPath, requestJson, str } from "./http.js";
import { OpenObserveAdmin } from "./admin.js";
import { OpenObserveLogExporter, OpenObserveOtlpLogExporter } from "./logs/exporter.js";
import { OpenObserveLogs } from "./logs/logs.js";
import { OpenObserveLogQuery } from "./logs/query.js";
import { OpenObserveStreams } from "./logs/streams.js";
import { OpenObserveTraceQuery } from "./traces/query.js";
import { initTracing, type OpenObserveTracingConfig } from "./traces/init.js";
import type { InitTracingOptions, TracingHandle } from "./tracing/index.js";
import type { LogExporter, TailHandle } from "./logging/index.js";

export type { CallOptions } from "./http.js";

/** Test seams (undici `MockAgent`, fake sleep). Not part of the stable API. */
export type ClientInternals = Pick<TransportOptions, "dispatcher" | "sleep" | "now">;

/** Options of {@link OpenObserveClient.logClient}. */
export interface OpenObserveLogClientOptions extends BatchingLogClientOptions {
  /** Target stream. Default: the config's `stream`. */
  stream?: string;
  /** `json` (`_json` ingestion, default) or `otlp` (OTLP/JSON to `/v1/logs`). */
  protocol?: "json" | "otlp";
}

/** Client for OpenObserve. */
export class OpenObserveClient implements ClientContext {
  /** The immutable configuration. */
  readonly config: OpenObserveConfig;
  /** Logs ingestion and search. */
  readonly logs: OpenObserveLogs;
  /** Stream management. */
  readonly streams: OpenObserveStreams;
  /** Trace queries on the config's `tracesStream`. */
  readonly traces: OpenObserveTraceQuery;
  /** Organizations, service accounts and passcode. */
  readonly admin: OpenObserveAdmin;
  readonly #transport: HttpTransport;
  readonly #logClients = new Set<BatchingLogClient>();
  readonly #tracingHandles = new Set<TracingHandle>();
  readonly #tails = new Set<TailHandle>();
  #closed: Promise<void> | null = null;

  /** Accepts a {@link OpenObserveConfig} or plain options. */
  constructor(config: OpenObserveConfigOptions = {}, internals: ClientInternals = {}) {
    const cfg = OpenObserveConfig.from(config);
    this.config = cfg;
    this.#transport = new HttpTransport({
      ...internals,
      config: cfg,
      defaultHeaders: (): Record<string, string> => {
        const auth = cfg.authorization();
        return auth === undefined ? {} : { authorization: auth };
      },
      knownSecrets: () => cfg.knownSecrets(),
    });
    this.logs = new OpenObserveLogs(this);
    this.streams = new OpenObserveStreams(this);
    this.traces = new OpenObserveTraceQuery(this);
    this.admin = new OpenObserveAdmin(this);
  }

  /** Builds a client from `GROW_OPENOBSERVE_*` / `OPENOBSERVE_*` environment variables. */
  static fromEnv(overrides: OpenObserveConfigOptions = {}): OpenObserveClient {
    return new OpenObserveClient(OpenObserveConfig.fromEnv(overrides));
  }

  /** The shared HTTP transport (for service modules). @internal */
  get transport(): HttpTransport {
    return this.#transport;
  }

  #isClosed(): boolean {
    return this.#closed !== null || this.#transport.closed;
  }

  /** @internal Throws `CancelledError` once {@link close} has been called. */
  ensureOpen(operation: string): void {
    if (this.#isClosed()) {
      throw new CancelledError(`${operation}: client is closed`);
    }
  }

  #own<T>(set: Set<T>, resource: T, stop: () => Promise<void>, operation: string): T {
    if (this.#isClosed()) {
      void Promise.allSettled([stop()]);
      throw new CancelledError(`${operation}: client is closed`);
    }
    set.add(resource);
    return resource;
  }

  /** @internal Tracks an active tail handle so {@link close} stops it. */
  trackTail(handle: TailHandle, operation: string): TailHandle {
    if (this.#isClosed()) {
      handle.stop();
      throw new CancelledError(`${operation}: client is closed`);
    }
    const tracked: TailHandle = {
      stop: (): void => {
        this.#tails.delete(tracked);
        handle.stop();
      },
    };
    this.#tails.add(tracked);
    return tracked;
  }

  /**
   * Unauthenticated liveness: `GET /healthz` → `{"status":"ok"}`. Never throws for an unhealthy
   * or unreachable service (only `CANCELLED` and `CONFIG`).
   */
  health(options: CallOptions = {}): Promise<HealthStatus> {
    return probeHealth(async () => {
      this.ensureOpen("health");
      const res = await requestJson(this, { path: "/healthz", operation: "health", ...options });
      const { status, ...details } = obj(res.data);
      return healthStatus(typeof status === "string" ? status : "ok", details);
    });
  }

  /**
   * Authenticated round trip: `GET /api/{org}/config`. Returns the latency in milliseconds;
   * `AuthenticationError` on bad or missing credentials.
   */
  async ping(options: CallOptions = {}): Promise<number> {
    this.ensureOpen("ping");
    const start = performance.now();
    await this.#transport.get(orgPath(this, "config"), {
      operation: "ping",
      responseType: "none",
      ...options,
    });
    return performance.now() - start;
  }

  /** Server version from the authenticated `GET /api/{org}/config` (e.g. `v1.1.2`). */
  async serverVersion(options: CallOptions = {}): Promise<string> {
    this.ensureOpen("serverVersion");
    const res = await requestJson(this, {
      path: orgPath(this, "config"),
      operation: "serverVersion",
      ...options,
    });
    const version = str(obj(res.data).version);
    if (version === undefined) {
      throw new UnsupportedError("serverVersion: the service does not report a version");
    }
    return version;
  }

  /**
   * A batching {@link LogClient} that exports to one stream. The client is flushed and closed by
   * {@link close}.
   */
  logClient(options: OpenObserveLogClientOptions = {}): BatchingLogClient {
    this.ensureOpen("logClient");
    const { stream, protocol, ...batching } = options;
    const client = new BatchingLogClient(this.logExporter(stream, protocol), batching);
    return this.#own(this.#logClients, client, () => client.close(), "logClient");
  }

  /**
   * The {@link LogExporter} used by {@link logClient}: `json` (`_json` ingestion, default) or
   * `otlp` (OTLP/JSON to `/v1/logs`) on a stream (default: the config's `stream`).
   */
  logExporter(
    stream: string = this.config.stream,
    protocol: "json" | "otlp" = "json",
  ): LogExporter {
    this.ensureOpen("logExporter");
    return protocol === "otlp"
      ? new OpenObserveOtlpLogExporter(this.logs, stream)
      : new OpenObserveLogExporter(this.logs, stream);
  }

  /**
   * {@link initTracing} with this client's connection settings (URL, org, credentials and
   * `tracesStream`); `config.openobserve` is ignored. The handle is shut down by {@link close}
   * (you may also call `shutdown()` on it earlier).
   */
  initTracing(config: OpenObserveTracingConfig, options: InitTracingOptions = {}): TracingHandle {
    this.ensureOpen("initTracing");
    const handle = initTracing({ ...config, openobserve: this.config }, options);
    return this.#own(this.#tracingHandles, handle, () => handle.shutdown(), "initTracing");
  }

  /** A {@link LogQueryClient} on a stream (default: the config's `stream`). */
  logQuery(stream: string = this.config.stream): OpenObserveLogQuery {
    this.ensureOpen("logQuery");
    return new OpenObserveLogQuery(this, this.logs, this.streams, stream);
  }

  /** A {@link TraceQueryClient} on a traces stream (default: the config's `tracesStream`). */
  traceQuery(stream: string = this.config.tracesStream): OpenObserveTraceQuery {
    this.ensureOpen("traceQuery");
    return new OpenObserveTraceQuery(this, stream);
  }

  /**
   * Stops active tails, flushes and closes every log client made by {@link logClient}, and shuts
   * down every tracing handle made by {@link initTracing}, then releases connections. Idempotent.
   */
  close(): Promise<void> {
    this.#closed ??= (async () => {
      const logClients = [...this.#logClients];
      const tracingHandles = [...this.#tracingHandles];
      const tails = [...this.#tails];
      this.#logClients.clear();
      this.#tracingHandles.clear();
      this.#tails.clear();
      for (const tail of tails) tail.stop();
      await Promise.allSettled([
        ...logClients.map((c) => c.close()),
        ...tracingHandles.map((h) => h.shutdown()),
      ]);
      await this.#transport.close();
    })();
    return this.#closed;
  }
}
