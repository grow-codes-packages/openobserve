import { inspect } from "node:util";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  AuthenticationError,
  CancelledError,
  ConfigError,
  NotFoundError,
  OpenObserveClient,
  OpenObserveConfig,
  OpenObserveError,
  REDACTED,
  RetryPolicy,
  Secret,
  UnsupportedError,
  VENDOR_ENV,
  normalizeStreamName,
} from "../src/index.js";
import { fx } from "./helpers/fixtures.js";
import { type MockServer, closedPort, startServer } from "./helpers/server.js";

const servers: MockServer[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => s.close()));
});

async function server(...args: Parameters<typeof startServer>): Promise<MockServer> {
  const s = await startServer(...args);
  servers.push(s);
  return s;
}

const fast = { retry: { maxRetries: 1, initialBackoffMs: 1 } };
const creds = { user: "admin@stack.local", password: "Gw1-secret-pass" };
const basic = (u: string, p: string): string =>
  `Basic ${Buffer.from(`${u}:${p}`).toString("base64")}`;

describe("OpenObserveConfig", () => {
  it("uses defaults and freezes", () => {
    const c = new OpenObserveConfig();
    expect(c.url).toBe("http://127.0.0.1:5080");
    expect(c.org).toBe("default");
    expect(c.stream).toBe("default");
    expect(c.tracesStream).toBe("default");
    expect(c.retry).toBeInstanceOf(RetryPolicy);
    expect(c.hasCredentials).toBe(false);
    expect(c.authorization()).toBeUndefined();
    expect(c.knownSecrets()).toEqual([]);
    expect(Object.isFrozen(c)).toBe(true);
    expect(OpenObserveConfig.from(c)).toBe(c);
    expect(OpenObserveConfig.ENV_PREFIX).toBe("GROW_OPENOBSERVE_");
    expect(VENDOR_ENV.url).toEqual(["OPENOBSERVE_URL"]);
  });

  it("builds Basic auth from user + password and user + token", () => {
    const p = new OpenObserveConfig(creds);
    expect(p.authorization()).toBe(basic(creds.user, creds.password));
    expect(p.knownSecrets()).toContain(creds.password);
    const t = new OpenObserveConfig({ user: "sa@x.io", token: new Secret("tok-123456") });
    expect(t.authorization()).toBe(basic("sa@x.io", "tok-123456"));
    expect(t.hasCredentials).toBe(true);
  });

  it("sends a pre-encoded Basic token verbatim without a user", () => {
    const c = new OpenObserveConfig({ token: "basic   YWJjOmRlZg==" });
    expect(c.authorization()).toBe("Basic YWJjOmRlZg==");
    expect(c.knownSecrets()).toContain("YWJjOmRlZg==");
  });

  it("normalizes stream names like the server", () => {
    expect(normalizeStreamName(" Sdk-Mixed.x ")).toBe("sdk_mixed_x");
    const c = new OpenObserveConfig({ stream: "App.Logs", tracesStream: "My-Traces" });
    expect(c.stream).toBe("app_logs");
    expect(c.tracesStream).toBe("my_traces");
  });

  it.each([
    [{ org: "" }, /org/],
    [{ org: "a/b" }, /org/],
    [{ stream: "  " }, /stream/],
    [{ tracesStream: " " }, /tracesStream/],
    [{ user: "u", password: "p", token: "t" }, /either password or token/],
    [{ user: "u", password: "" }, /requires password or token/],
    [{ user: "u", token: "  " }, /blank/],
    [{ password: "p" }, /user is required/],
    [{ token: "raw" }, /user is required/],
    [{ user: "u" }, /requires password or token/],
    [{ url: "ftp://x" }, /url/i],
  ])("rejects %o", (options, message) => {
    expect(() => new OpenObserveConfig(options)).toThrow(ConfigError);
    expect(() => new OpenObserveConfig(options)).toThrow(message);
  });

  it("redacts credentials in every debug form", () => {
    const c = new OpenObserveConfig({ ...creds, headers: { "x-extra": "v" } });
    for (const text of [c.toString(), JSON.stringify(c), inspect(c)]) {
      expect(text).not.toContain(creds.password);
      expect(text).toContain(REDACTED);
      expect(text).toContain(creds.user);
    }
    expect(new OpenObserveConfig({ token: "Basic abcd" }).toJSON().password).toBeNull();
    expect(new OpenObserveConfig().toJSON().token).toBeNull();
  });

  it("fromEnv: GROW_ beats vendor beats default; overrides win", () => {
    const env = {
      GROW_OPENOBSERVE_URL: "http://grow:5080",
      OPENOBSERVE_URL: "http://vendor:5080",
      OPENOBSERVE_ORG: "acme",
      OPENOBSERVE_USER: "root@x.io",
      OPENOBSERVE_PASSWORD: "pw-12345",
      OPENOBSERVE_STREAM: "app",
      GROW_OPENOBSERVE_TRACES_STREAM: "tr",
      GROW_OPENOBSERVE_REQUEST_TIMEOUT: "5s",
    };
    const c = OpenObserveConfig.fromEnv({}, env);
    expect(c.url).toBe("http://grow:5080");
    expect(c.org).toBe("acme");
    expect(c.user).toBe("root@x.io");
    expect(c.password?.reveal()).toBe("pw-12345");
    expect(c.stream).toBe("app");
    expect(c.tracesStream).toBe("tr");
    expect(c.requestTimeoutMs).toBe(5000);
    expect(OpenObserveConfig.fromEnv({ org: "other" }, env).org).toBe("other");
    expect(OpenObserveConfig.fromEnv({}, {}).url).toBe(OpenObserveConfig.DEFAULT_URL);
  });

  it("fromEnv: an explicit token drops the env password and vice versa", () => {
    const env = {
      OPENOBSERVE_USER: "u@x.io",
      OPENOBSERVE_PASSWORD: "pw-1",
      OPENOBSERVE_TOKEN: "t-1",
    };
    expect(() => OpenObserveConfig.fromEnv({}, env)).toThrow(/either password or token/);
    const t = OpenObserveConfig.fromEnv({ token: "t-2" }, env);
    expect(t.password).toBeUndefined();
    expect(t.token?.reveal()).toBe("t-2");
    const p = OpenObserveConfig.fromEnv({ password: "pw-2" }, env);
    expect(p.token).toBeUndefined();
    expect(p.password?.reveal()).toBe("pw-2");
  });

  it("fromEnv: invalid values name the variable, never the value", () => {
    expect(() =>
      OpenObserveConfig.fromEnv({}, { GROW_OPENOBSERVE_MAX_RETRIES: "lots-secret" }),
    ).toThrow(/GROW_OPENOBSERVE_MAX_RETRIES/);
  });
});

describe("OpenObserveClient core", () => {
  it("health maps /healthz", async () => {
    const s = await server([fx("health.ok")]);
    const client = new OpenObserveClient({ url: s.url });
    expect(await client.health()).toEqual({ healthy: true, status: "ok", details: {} });
    expect(s.requests[0]?.url).toBe("/healthz");
    expect(s.requests[0]?.headers.authorization).toBeUndefined();
    await client.close();
  });

  it("health tolerates bodies without status and reports unreachable", async () => {
    const s = await server([{ status: 200, body: "" }]);
    const client = new OpenObserveClient({ url: s.url });
    expect((await client.health()).status).toBe("ok");
    const down = new OpenObserveClient({ url: `http://127.0.0.1:${await closedPort()}`, ...fast });
    const h = await down.health();
    expect(h.healthy).toBe(false);
    expect(h.status).toBe("unreachable");
    await Promise.all([client.close(), down.close()]);
  });

  it("ping and serverVersion use the authenticated /api/{org}/config", async () => {
    const s = await server([fx("ping.ok")]);
    const client = new OpenObserveClient({ url: s.url, org: "acme", ...creds });
    expect(await client.ping()).toBeGreaterThanOrEqual(0);
    expect(await client.serverVersion()).toBe("v1.1.2");
    expect(s.requests[0]?.url).toBe("/api/acme/config");
    expect(s.requests[0]?.headers.authorization).toBe(basic(creds.user, creds.password));
    expect(s.requests[0]?.headers["user-agent"]).toMatch(
      /^grow-codes-openobserve\/\S+ \(typescript\)$/,
    );
    await client.close();
  });

  it("ping maps the plain-text 401 and never leaks credentials", async () => {
    const s = await server([fx("ping.401")]);
    const client = new OpenObserveClient({ url: s.url, ...creds });
    const err = await client.ping().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(AuthenticationError);
    expect((err as OpenObserveError).httpStatus).toBe(401);
    expect((err as OpenObserveError).message).toContain("Unauthorized Access");
    expect(JSON.stringify(err)).not.toContain(creds.password);
    await client.close();
  });

  it("serverVersion throws UnsupportedError without a version", async () => {
    const s = await server([{ status: 200, body: { build_type: "opensource" } }]);
    const client = new OpenObserveClient({ url: s.url, ...creds });
    await expect(client.serverVersion()).rejects.toBeInstanceOf(UnsupportedError);
    await client.close();
  });

  it("rejects invalid JSON bodies with ValidationError", async () => {
    const s = await server([{ status: 200, body: "{not json" }]);
    const client = new OpenObserveClient({ url: s.url, ...creds });
    await expect(client.serverVersion()).rejects.toThrow(/invalid JSON/);
    await client.close();
  });

  it("maps 404 plain text to NotFoundError", async () => {
    const s = await server([fx("search.404_unknown_org")]);
    const client = new OpenObserveClient({ url: s.url, ...creds });
    await expect(client.logs.search('SELECT * FROM "x"')).rejects.toBeInstanceOf(NotFoundError);
    await client.close();
  });

  it("fromEnv builds a client; close is idempotent and closes log clients", async () => {
    const s = await server([fx("ingestJson.ok")]);
    const prev = process.env.GROW_OPENOBSERVE_URL;
    process.env.GROW_OPENOBSERVE_URL = s.url;
    try {
      const client = OpenObserveClient.fromEnv({ ...creds, stream: "sdk_logs_6moiazbq" });
      expect(client.config.url).toBe(s.url);
      expect(client.transport).toBeDefined();
      const logs = client.logClient({ batch: { flushIntervalMs: 60_000 } });
      logs.send({ message: "bye" });
      await client.close();
      await client.close();
      expect(logs.stats().sent).toBe(1);
      expect(s.requests[0]?.url).toBe("/api/default/sdk_logs_6moiazbq/_json");
      await expect(client.ping()).rejects.toThrow(/closed/);
    } finally {
      if (prev === undefined) delete process.env.GROW_OPENOBSERVE_URL;
      else process.env.GROW_OPENOBSERVE_URL = prev;
    }
  });

  it("logQuery and traceQuery default to the config streams", async () => {
    const client = new OpenObserveClient({ stream: "A", tracesStream: "B" });
    expect(client.logQuery().stream).toBe("a");
    expect(client.logQuery("Other").stream).toBe("other");
    expect(client.traces.stream).toBe("b");
    expect(client.traceQuery("T.2").stream).toBe("t_2");
    await client.close();
  });

  it("closed client rejects factories and RPCs with CANCELLED before validation or timers", async () => {
    const client = new OpenObserveClient({ url: "http://127.0.0.1:1", ...creds });
    await client.close();

    const expectCancelled = (fn: () => unknown, operation: string): void => {
      let thrown: unknown;
      try {
        fn();
      } catch (err) {
        thrown = err;
      }
      expect(thrown).toBeInstanceOf(CancelledError);
      expect(thrown).not.toBeInstanceOf(ConfigError);
      const err = thrown as CancelledError;
      expect(err.code).toBe("CANCELLED");
      expect(err.retryable).toBe(false);
      expect(err.message).toBe(`${operation}: client is closed`);
    };

    const setIntervalSpy = vi.spyOn(globalThis, "setInterval");
    try {
      // Invalid batch/tracing/stream options must still fail with CANCELLED (not CONFIG/VALIDATION).
      expectCancelled(() => client.logClient({ batch: { flushIntervalMs: 0 } }), "logClient");
      expectCancelled(() => client.logClient(), "logClient");
      expectCancelled(() => client.logExporter(), "logExporter");
      expectCancelled(() => client.initTracing({ serviceName: " " }), "initTracing");
      expectCancelled(() => client.logQuery(" "), "logQuery");
      expectCancelled(() => client.traceQuery(" "), "traceQuery");
      expect(setIntervalSpy).not.toHaveBeenCalled();
    } finally {
      setIntervalSpy.mockRestore();
    }

    for (const [call, op] of [
      [() => client.health(), "health"],
      [() => client.ping(), "ping"],
      [() => client.serverVersion(), "serverVersion"],
    ] as const) {
      const err = await call().catch((e: unknown) => e);
      expect(err).toBeInstanceOf(CancelledError);
      expect(err).toMatchObject({
        code: "CANCELLED",
        retryable: false,
        message: `${op}: client is closed`,
      });
    }
  });

  it("enforces closed state immediately while close() is in progress and when transport is closed", async () => {
    let requestArrived!: () => void;
    const arrived = new Promise<void>((resolve) => {
      requestArrived = resolve;
    });
    let releaseResponse!: () => void;
    const released = new Promise<void>((resolve) => {
      releaseResponse = resolve;
    });
    const s = await server(async () => {
      requestArrived();
      await released;
      return fx("ingestJson.ok");
    });

    const client = new OpenObserveClient({ url: s.url, ...creds, stream: "sdk_logs_6moiazbq" });
    const query = client.logQuery();
    const logs = client.logClient({ batch: { flushIntervalMs: 60_000 } });
    logs.send({ message: "in-flight" });

    const closing = client.close();
    await arrived;
    // Transport is still open so the tracked log client can finish flushing,
    // yet new client-bound operations are already rejected with CANCELLED.
    expect(client.transport.closed).toBe(false);
    expect(client.close()).toBe(closing);

    const setIntervalSpy = vi.spyOn(globalThis, "setInterval");
    const setTimeoutSpy = vi.spyOn(globalThis, "setTimeout");
    try {
      expect(() => client.logClient({ batch: { flushIntervalMs: 0 } })).toThrow(CancelledError);
      expect(() => client.logClient()).toThrow("logClient: client is closed");
      expect(() => client.initTracing({ serviceName: " " })).toThrow(
        "initTracing: client is closed",
      );
      expect(() => client.logExporter()).toThrow("logExporter: client is closed");
      expect(() => client.logQuery(" ")).toThrow("logQuery: client is closed");
      expect(() => client.traceQuery(" ")).toThrow("traceQuery: client is closed");
      expect(() => client.logs.tail(" ", () => undefined)).toThrow("logs.tail: client is closed");
      expect(() => query.tail("SELECT * FROM sdk_logs_6moiazbq", () => undefined)).toThrow(
        "logs.tail: client is closed",
      );
      expect(() => query.tail("needle", () => undefined)).toThrow("logs.tail: client is closed");
      expect(setIntervalSpy).not.toHaveBeenCalled();
      expect(setTimeoutSpy).not.toHaveBeenCalled();
    } finally {
      setIntervalSpy.mockRestore();
      setTimeoutSpy.mockRestore();
    }
    await expect(client.ping()).rejects.toMatchObject({
      code: "CANCELLED",
      retryable: false,
      message: "ping: client is closed",
    });

    releaseResponse();
    await closing;
    expect(client.transport.closed).toBe(true);
    expect(logs.stats().sent).toBe(1);

    // Direct transport closure also enforces closed state on client factories.
    const direct = new OpenObserveClient({ url: "http://127.0.0.1:1" });
    await direct.transport.close();
    expect(() => direct.logClient()).toThrow("logClient: client is closed");
    expect(() => direct.initTracing({ serviceName: "svc" })).toThrow(
      "initTracing: client is closed",
    );
    await direct.close();

    // If client.close() races inside logClient option resolution, the created client is shut down.
    const racing = new OpenObserveClient({ url: "http://127.0.0.1:1" });
    let raceClose: Promise<void> | undefined;
    const clearIntervalSpy = vi.spyOn(globalThis, "clearInterval");
    try {
      expect(() =>
        racing.logClient({
          batch: {
            get flushIntervalMs(): number {
              raceClose = racing.close();
              return 60_000;
            },
          },
        }),
      ).toThrow("logClient: client is closed");
      await raceClose;
      expect(clearIntervalSpy).toHaveBeenCalled();
    } finally {
      clearIntervalSpy.mockRestore();
    }
  });
});
