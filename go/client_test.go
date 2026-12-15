package openobserve

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestConfig(t *testing.T) {
	t.Run("core.config.env-precedence", func(t *testing.T) {
		env := map[string]string{
			"OPENOBSERVE_URL": "http://vendor:5080", "OPENOBSERVE_ORG": "vendor-org", "OPENOBSERVE_USER": "v@x.io",
			"OPENOBSERVE_PASSWORD": "vendor-pw", "OPENOBSERVE_STREAM": "vlogs", "OPENOBSERVE_TRACES_STREAM": "vtraces",
		}
		cfg, err := ConfigFromEnvWith(Config{}, env)
		if err != nil || cfg.URL != "http://vendor:5080" || cfg.Org != "vendor-org" || cfg.User != "v@x.io" ||
			cfg.Password.Reveal() != "vendor-pw" || cfg.Stream != "vlogs" || cfg.TracesStream != "vtraces" {
			t.Fatalf("vendor env: %v %s", err, cfg)
		}
		env[EnvPrefix+"URL"] = "http://grow:1"
		env[EnvPrefix+"ORG"] = "grow-org"
		env[EnvPrefix+"STREAM"] = "glogs"
		cfg, _ = ConfigFromEnvWith(Config{}, env)
		if cfg.URL != "http://grow:1" || cfg.Org != "grow-org" || cfg.Stream != "glogs" {
			t.Fatalf("GROW_* must beat vendor: %s", cfg)
		}
		cfg, _ = ConfigFromEnvWith(Config{CommonConfig: CommonConfig{URL: "https://explicit"}, Org: "e", Password: NewSecret("explicit")}, env)
		if cfg.URL != "https://explicit" || cfg.Org != "e" || cfg.Password.Reveal() != "explicit" {
			t.Fatal("explicit must win")
		}
		cfg, err = ConfigFromEnvWith(Config{}, map[string]string{"OPENOBSERVE_USER": "u", "OPENOBSERVE_TOKEN": "tok"})
		if err != nil || cfg.URL != DefaultURL || cfg.Org != DefaultOrg || cfg.Stream != DefaultStream ||
			cfg.TracesStream != DefaultStream || cfg.Token.Reveal() != "tok" || cfg.RequestTimeout != DefaultRequestTimeout {
			t.Fatalf("defaults: %v %s", err, cfg)
		}
		_, err = ConfigFromEnvWith(Config{}, map[string]string{EnvPrefix + "TOTAL_TIMEOUT": "forever-xyz"})
		if !errors.Is(err, ErrConfig) || !strings.Contains(err.Error(), EnvPrefix+"TOTAL_TIMEOUT") || strings.Contains(err.Error(), "forever-xyz") {
			t.Fatalf("invalid value: %v", err)
		}
		t.Setenv(EnvPrefix+"URL", "http://process-env:9")
		t.Setenv(EnvPrefix+"USER", "u")
		t.Setenv(EnvPrefix+"PASSWORD", "p")
		if cfg, err := ConfigFromEnv(); err != nil || cfg.URL != "http://process-env:9" {
			t.Fatalf("process env: %v %s", err, cfg)
		}
	})

	t.Run("validate", func(t *testing.T) {
		base := Config{User: "u", Password: NewSecret("p")}
		cases := map[string]Config{
			"no credentials":     {User: "u"},
			"both credentials":   {User: "u", Password: NewSecret("p"), Token: NewSecret("t")},
			"token without user": {Token: NewSecret("raw")},
			"pw without user":    {Password: NewSecret("p")},
			"bad org":            {User: "u", Password: NewSecret("p"), Org: "a/b"},
			"blank stream":       {User: "u", Password: NewSecret("p"), Stream: "  "},
			"bad url":            {User: "u", Password: NewSecret("p"), CommonConfig: CommonConfig{URL: "ftp://x"}},
		}
		for name, cfg := range cases {
			if err := cfg.Validate(); !errors.Is(err, ErrConfig) {
				t.Errorf("%s: %v", name, err)
			}
			if _, err := NewClient(cfg); !errors.Is(err, ErrConfig) {
				t.Errorf("%s NewClient: %v", name, err)
			}
		}
		if err := base.Validate(); err != nil {
			t.Fatal(err)
		}
		if err := (Config{Token: NewSecret("Basic abc")}).Validate(); err != nil {
			t.Fatalf("pre-encoded token needs no user: %v", err)
		}
	})

	t.Run("core.redaction.config", func(t *testing.T) {
		cfg := Config{User: "u@x.io", Password: NewSecret("pw-SECRET"), Token: NewSecret("tok-SECRET")}
		for _, s := range []string{cfg.String(), cfg.GoString(), fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg)} {
			if strings.Contains(s, "SECRET") || !strings.Contains(s, Redacted) || !strings.Contains(s, "u@x.io") {
				t.Fatalf("leak: %s", s)
			}
		}
	})
}

func TestBasicAuth(t *testing.T) {
	enc := func(s string) string { return "Basic " + base64.StdEncoding.EncodeToString([]byte(s)) }
	if got := basicAuth(Config{User: "u", Password: NewSecret("p")}); got != enc("u:p") {
		t.Fatal(got)
	}
	if got := basicAuth(Config{User: "sa@x", Token: NewSecret("tok")}); got != enc("sa@x:tok") {
		t.Fatal(got)
	}
	if got := basicAuth(Config{Token: NewSecret("Basic xyz")}); got != "Basic xyz" {
		t.Fatal(got)
	}
}

func TestClientCore(t *testing.T) {
	m := newMock(t, map[string][]string{
		"GET /healthz":            {"health.ok"},
		"GET /api/default/config": {"ping.ok"},
	})

	t.Run("health ping version", func(t *testing.T) {
		c := newOOClient(t, m.URL, nil)
		if hs, err := c.Health(t.Context()); err != nil || !hs.Healthy || hs.Status != "ok" {
			t.Fatalf("health %+v %v", hs, err)
		}
		if m.last().Header.Get("Authorization") != "" {
			t.Fatal("health must not send credentials")
		}
		if d, err := c.Ping(t.Context()); err != nil || d <= 0 {
			t.Fatalf("ping %s %v", d, err)
		}
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte(testUser+":"+testPassword))
		if got := m.last().Header.Get("Authorization"); got != want {
			t.Fatalf("auth header %q", got)
		}
		if ua := m.last().Header.Get("User-Agent"); !strings.HasPrefix(ua, "grow-codes-openobserve/") || !strings.HasSuffix(ua, "(go)") {
			t.Fatalf("UA %q", ua)
		}
		if v, err := c.ServerVersion(t.Context()); err != nil || v != "v1.1.2" {
			t.Fatalf("version %q %v", v, err)
		}
		if c.Config().URL != m.URL || c.Config().Org != DefaultOrg {
			t.Fatal("Config()")
		}
	})

	t.Run("core.close.idempotent", func(t *testing.T) {
		c := newOOClient(t, m.URL, nil)
		lc, err := c.NewLogClient("s", LogClientOptions{})
		if err != nil {
			t.Fatal(err)
		}
		first, second := c.Close(), c.Close()
		if first != nil || second != nil {
			t.Fatal("close")
		}
		if _, err := c.Ping(t.Context()); !errors.Is(err, ErrCancelled) {
			t.Fatalf("after close: %v", err)
		}
		if lc.Close(t.Context()) != nil {
			t.Fatal("log client already closed by Client.Close")
		}
	})

	t.Run("close reports log client flush errors", func(t *testing.T) {
		bad := newMock(t, map[string][]string{"POST /api/default/s/_json": {"ingestJson.401"}})
		c := newOOClient(t, bad.URL, nil)
		lc, _ := c.NewLogClient("s", LogClientOptions{Batch: BatchOptions{OnError: func(error, []LogRecord) {}}})
		lc.Send(t.Context(), LogInput{Message: "x"})
		_ = c.Close()
	})

	t.Run("core.health.unreachable", func(t *testing.T) {
		c := newOOClient(t, "http://"+closedAddr(t), func(cfg *Config) { cfg.ConnectTimeout = time.Second })
		if hs, err := c.Health(t.Context()); err != nil || hs.Healthy || hs.Status != "unreachable" {
			t.Fatalf("hs=%+v err=%v", hs, err)
		}
	})

	t.Run("from env", func(t *testing.T) {
		t.Setenv("OPENOBSERVE_URL", m.URL)
		t.Setenv("OPENOBSERVE_USER", testUser)
		t.Setenv("OPENOBSERVE_PASSWORD", testPassword)
		c, err := NewClientFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		if _, err := c.Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Setenv(EnvPrefix+"URL", "mailto:x")
		if _, err := NewClientFromEnv(); !errors.Is(err, ErrConfig) {
			t.Fatalf("bad env: %v", err)
		}
	})

	t.Run("bad tls config", func(t *testing.T) {
		_, err := NewClient(Config{User: "u", Password: NewSecret("p"), CommonConfig: CommonConfig{TLS: TLSConfig{CACertPEM: "not pem"}}})
		if !errors.Is(err, ErrConfig) {
			t.Fatal(err)
		}
	})
}

func TestErrorMapping(t *testing.T) {
	cases := []struct {
		fixture string
		code    ErrorCode
		text    string
		reqID   string
	}{
		{"ping.401", ErrorCodeAuthentication, "Unauthorized Access", ""},
		{"search.400_stream_not_found", ErrorCodeNotFound, "Search stream not found", "01a1f050f79b75028dc692d5e926b1aa"},
		{"search.400_unknown_field", ErrorCodeValidation, "unknown field 'nocol'", "01a1f050f79c7371a52fd2c60aa5a0d2"},
		{"search.404_unknown_org", ErrorCodeNotFound, "Organization not found", ""},
		{"search.422_missing_start_time", ErrorCodeValidation, "Failed to deserialize", ""},
		{"createServiceAccount.400_duplicate", ErrorCodeConflict, "User already exists", ""},
		{"getStreamSchema.404", ErrorCodeNotFound, "stream not found", ""},
		{"otlpLogs.400_invalid_protobuf", ErrorCodeValidation, "", ""},
		{"getDependencies.404_oss", ErrorCodeNotFound, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			m := newMock(t, map[string][]string{"GET /api/default/config": {tc.fixture}})
			c := newOOClient(t, m.URL, nil)
			_, err := c.Ping(t.Context())
			e := asError(t, err)
			if e.Code != tc.code || !strings.Contains(e.Message, tc.text) || e.RequestID != tc.reqID || !strings.HasPrefix(e.Message, "ping: ") {
				t.Fatalf("%+v", e)
			}
			if strings.Contains(e.Message, testPassword) {
				t.Fatal("secret in message")
			}
		})
	}

	t.Run("core.redaction.error-text", func(t *testing.T) {
		m := newMock(t, nil)
		m.handle("GET /api/default/config", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":400,"message":"bad password ` + testPassword + `"}`))
		})
		_, err := newOOClient(t, m.URL, nil).Ping(t.Context())
		if e := asError(t, err); strings.Contains(e.Message, testPassword) || !strings.Contains(e.Message, Redacted) {
			t.Fatalf("%v", e)
		}
	})

	t.Run("retryable statuses keep retry-after", func(t *testing.T) {
		m := newMock(t, nil)
		m.handle("GET /api/default/config", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
		})
		_, err := newOOClient(t, m.URL, nil).Ping(t.Context())
		if e := asError(t, err); e.Code != ErrorCodeRateLimited || !e.Retryable || e.RetryAfter != 120*time.Second {
			t.Fatalf("%+v", e)
		}
	})

	t.Run("non-status errors pass through", func(t *testing.T) {
		c := newOOClient(t, m0(t), nil)
		if err := c.mapError("op", errors.New("plain"), nil); err.Error() != "plain" {
			t.Fatal(err)
		}
	})

	t.Run("json body without message", func(t *testing.T) {
		m := newMock(t, nil)
		m.handle("GET /api/default/config", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"nested text"}`))
		})
		_, err := newOOClient(t, m.URL, nil).Ping(t.Context())
		if e := asError(t, err); !strings.Contains(e.Message, "nested text") {
			t.Fatalf("%v", e)
		}
	})

	t.Run("multi-line text keeps first line", func(t *testing.T) {
		m := newMock(t, nil)
		m.handle("GET /api/default/config", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("first line\nsecond line"))
		})
		_, err := newOOClient(t, m.URL, nil).Ping(t.Context())
		if e := asError(t, err); !strings.Contains(e.Message, "first line") || strings.Contains(e.Message, "second") {
			t.Fatalf("%v", e)
		}
	})

	t.Run("invalid JSON success body", func(t *testing.T) {
		m := newMock(t, nil)
		m.handle("GET /api/default/config", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("nope")) })
		if _, err := newOOClient(t, m.URL, nil).ServerVersion(t.Context()); !errors.Is(err, ErrUnavailable) {
			t.Fatal(err)
		}
	})

	t.Run("no version", func(t *testing.T) {
		m := newMock(t, nil)
		m.handle("GET /api/default/config", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("{}")) })
		if _, err := newOOClient(t, m.URL, nil).ServerVersion(t.Context()); !errors.Is(err, ErrUnsupported) {
			t.Fatal(err)
		}
	})
}

// m0 returns the URL of a mock without routes.
func m0(t *testing.T) string { return newMock(t, nil).URL }

func TestCaptureTransport(t *testing.T) {
	// Without a capture in the context the response passes through untouched.
	m := newMock(t, map[string][]string{"GET /x": {"ping.401"}})
	ct := &captureTransport{base: http.DefaultTransport}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, m.URL+"/x", nil)
	resp, err := ct.RoundTrip(req)
	if err != nil || resp.StatusCode != 401 {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	// Transport errors are returned as is.
	req, _ = http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+closedAddr(t)+"/x", nil)
	if _, err := ct.RoundTrip(req); err == nil {
		t.Fatal("expected error")
	}
}

func assertClosedErr(t *testing.T, err error, wantOp string) {
	t.Helper()
	if !errors.Is(err, ErrCancelled) {
		t.Fatalf("got %v, want ErrCancelled", err)
	}
	e := asError(t, err)
	if e.Code != ErrorCodeCancelled || e.Retryable {
		t.Fatalf("got %+v, want non-retryable CANCELLED", e)
	}
	wantMsg := wantOp + ": client is closed"
	if e.Message != wantMsg {
		t.Fatalf("message = %q, want %q", e.Message, wantMsg)
	}
}

type failingShutdownProcessor struct {
	mu   sync.Mutex
	shut bool
	err  error
}

func (p *failingShutdownProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) {}
func (p *failingShutdownProcessor) OnEnd(sdktrace.ReadOnlySpan)                     {}
func (p *failingShutdownProcessor) ForceFlush(context.Context) error                { return nil }
func (p *failingShutdownProcessor) Shutdown(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.shut = true
	return p.err
}

func TestClientClosedFactories(t *testing.T) {
	t.Run("closed client rejects factories before validation and globals", func(t *testing.T) {
		prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
		sentinelTP := sdktrace.NewTracerProvider()
		sentinelProp := propagation.NewCompositeTextMapPropagator(propagation.Baggage{})
		otel.SetTracerProvider(sentinelTP)
		otel.SetTextMapPropagator(sentinelProp)
		t.Cleanup(func() {
			otel.SetTracerProvider(prevTP)
			otel.SetTextMapPropagator(prevProp)
			_ = sentinelTP.Shutdown(context.Background())
		})

		c := newOOClient(t, m0(t), nil)
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}

		// NewLogClient: valid and invalid options both fail with CANCELLED (beats CONFIG).
		if lc, err := c.NewLogClient("s", LogClientOptions{}); lc != nil {
			t.Fatal("expected nil log client")
		} else {
			assertClosedErr(t, err, "newLogClient")
		}
		if lc, err := c.NewLogClient("s", LogClientOptions{Batch: BatchOptions{MaxQueueSize: -1}}); lc != nil {
			t.Fatal("expected nil log client")
		} else {
			assertClosedErr(t, err, "newLogClient")
		}

		// NewLogClientWith: nil exporter must fail with CANCELLED, not CONFIG.
		if lc, err := c.NewLogClientWith(nil, LogClientOptions{}); lc != nil {
			t.Fatal("expected nil log client")
		} else {
			assertClosedErr(t, err, "newLogClientWith")
		}
		exp := newLtExporter()
		if lc, err := c.NewLogClientWith(exp, LogClientOptions{}); lc != nil {
			t.Fatal("expected nil log client")
		} else {
			assertClosedErr(t, err, "newLogClientWith")
		}
		exp.mu.Lock()
		shutdowns := exp.shutdowns
		exp.mu.Unlock()
		if shutdowns != 0 {
			t.Fatalf("exporter must not be started or shut down when already closed: %d", shutdowns)
		}

		// InitTracing: valid config with SetGlobal (DisableSetGlobal=false) leaves globals untouched.
		proc := &ttProcessor{}
		if h, err := c.InitTracing(t.Context(), TracingConfig{
			ServiceName:    "svc",
			SpanProcessors: []sdktrace.SpanProcessor{proc},
		}); h != nil {
			t.Fatal("expected nil tracing handle")
		} else {
			assertClosedErr(t, err, "initTracing")
		}
		// InitTracing: invalid config still returns CANCELLED (beats CONFIG) and leaves globals untouched.
		if h, err := c.InitTracing(t.Context(), TracingConfig{Protocol: Protocol("invalid")}); h != nil {
			t.Fatal("expected nil tracing handle")
		} else {
			assertClosedErr(t, err, "initTracing")
		}
		if otel.GetTracerProvider() != sentinelTP {
			t.Fatal("global tracer provider mutated after close")
		}
		if len(otel.GetTextMapPropagator().Fields()) != len(sentinelProp.Fields()) ||
			otel.GetTextMapPropagator().Fields()[0] != sentinelProp.Fields()[0] {
			t.Fatal("global propagator mutated after close")
		}
		proc.mu.Lock()
		procShut := proc.shut
		proc.mu.Unlock()
		if procShut {
			t.Fatal("span processor must not be started or shut down when already closed")
		}

		// Tail factories reject before argument validation and spawn no goroutines.
		if h, err := c.LogQuery("").Tail(t.Context(), "", nil, TailOptions{}); h != nil {
			t.Fatal("expected nil tail handle")
		} else {
			assertClosedErr(t, err, "logs.tail")
		}
		if h, err := c.LogQuery("").Tail(t.Context(), "", func(LogRecord) {}, TailOptions{}); h != nil {
			t.Fatal("expected nil tail handle")
		} else {
			assertClosedErr(t, err, "logs.tail")
		}
		if h, err := c.Logs().Tail(t.Context(), " ", nil, LogTailOptions{}); h != nil {
			t.Fatal("expected nil tail handle")
		} else {
			assertClosedErr(t, err, "logs.tail")
		}
		if h, err := c.Logs().Tail(t.Context(), "s", func(map[string]any) {}, LogTailOptions{}); h != nil {
			t.Fatal("expected nil tail handle")
		} else {
			assertClosedErr(t, err, "logs.tail")
		}

		c.mu.Lock()
		leaked := len(c.logClients) + len(c.tracingHandles) + len(c.tails)
		c.mu.Unlock()
		if leaked != 0 {
			t.Fatalf("leaked resources on closed client: %d", leaked)
		}
	})

	t.Run("close shuts down owned tracing handles and stops active tails", func(t *testing.T) {
		prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
		t.Cleanup(func() {
			otel.SetTracerProvider(prevTP)
			otel.SetTextMapPropagator(prevProp)
		})

		m := newMock(t, nil)
		m.handle("POST /api/default/_search", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"hits":[]}`))
		})
		c := newOOClient(t, m.URL, nil)

		procGlobal := &ttProcessor{}
		hGlobal, err := c.InitTracing(t.Context(), TracingConfig{
			ServiceName:    "svc-global",
			Compression:    CompressionNone,
			SpanProcessors: []sdktrace.SpanProcessor{procGlobal},
		})
		if err != nil {
			t.Fatal(err)
		}
		if hGlobal.Config().DisableSetGlobal {
			t.Fatal("expected DisableSetGlobal=false on returned config")
		}
		if otel.GetTracerProvider() != hGlobal.TracerProvider() {
			t.Fatal("global tracer provider not installed")
		}

		wantErr := errors.New("processor shutdown boom")
		procFail := &failingShutdownProcessor{err: wantErr}
		hLocal, err := c.InitTracing(t.Context(), TracingConfig{
			ServiceName:      "svc-local",
			DisableSetGlobal: true,
			Compression:      CompressionNone,
			SpanProcessors:   []sdktrace.SpanProcessor{procFail},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !hLocal.Config().DisableSetGlobal {
			t.Fatal("expected DisableSetGlobal=true on returned config")
		}
		if otel.GetTracerProvider() != hGlobal.TracerProvider() {
			t.Fatal("DisableSetGlobal=true must not overwrite global tracer provider")
		}

		// Invalid tracing config on open client still returns ErrConfig.
		if _, err := c.InitTracing(t.Context(), TracingConfig{}); !errors.Is(err, ErrConfig) {
			t.Fatalf("invalid tracing config on open client: %v", err)
		}

		th, err := c.LogQuery("").Tail(t.Context(), "", func(LogRecord) {}, TailOptions{Interval: time.Hour})
		if err != nil {
			t.Fatal(err)
		}

		firstErr := c.Close()
		secondErr := c.Close()
		if !errors.Is(firstErr, wantErr) || !errors.Is(secondErr, wantErr) {
			t.Fatalf("close errors = (%v, %v), want %v", firstErr, secondErr, wantErr)
		}

		procGlobal.mu.Lock()
		globalShut := procGlobal.shut
		procGlobal.mu.Unlock()
		procFail.mu.Lock()
		failShut := procFail.shut
		procFail.mu.Unlock()
		if !globalShut || !failShut {
			t.Fatalf("tracing handles not shut down by Client.Close: global=%t fail=%t", globalShut, failShut)
		}

		// Tail handle was already stopped by Close(); calling Stop again returns immediately.
		th.Stop()
	})

	t.Run("race-loss registration shuts down new resource without leaking", func(t *testing.T) {
		t.Run("NewLogClient", func(t *testing.T) {
			c := newOOClient(t, m0(t), nil)
			c.beforeRegister = func() { _ = c.Close() }
			lc, err := c.NewLogClient("s", LogClientOptions{})
			if lc != nil {
				t.Fatal("expected nil log client")
			}
			assertClosedErr(t, err, "newLogClient")
			c.mu.Lock()
			n := len(c.logClients)
			c.mu.Unlock()
			if n != 0 {
				t.Fatalf("leaked %d log clients", n)
			}
		})

		t.Run("NewLogClientWith", func(t *testing.T) {
			c := newOOClient(t, m0(t), nil)
			c.beforeRegister = func() { _ = c.Close() }
			exp := newLtExporter()
			lc, err := c.NewLogClientWith(exp, LogClientOptions{})
			if lc != nil {
				t.Fatal("expected nil log client")
			}
			assertClosedErr(t, err, "newLogClientWith")
			exp.mu.Lock()
			shutdowns := exp.shutdowns
			exp.mu.Unlock()
			if shutdowns != 1 {
				t.Fatalf("expected newly created log client to be shut down once, got %d", shutdowns)
			}
			c.mu.Lock()
			n := len(c.logClients)
			c.mu.Unlock()
			if n != 0 {
				t.Fatalf("leaked %d log clients", n)
			}
		})

		t.Run("InitTracing", func(t *testing.T) {
			prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
			sentinelTP := sdktrace.NewTracerProvider()
			sentinelProp := propagation.NewCompositeTextMapPropagator(propagation.Baggage{})
			otel.SetTracerProvider(sentinelTP)
			otel.SetTextMapPropagator(sentinelProp)
			t.Cleanup(func() {
				otel.SetTracerProvider(prevTP)
				otel.SetTextMapPropagator(prevProp)
				_ = sentinelTP.Shutdown(context.Background())
			})

			c := newOOClient(t, m0(t), nil)
			c.beforeRegister = func() { _ = c.Close() }
			proc := &ttProcessor{}
			h, err := c.InitTracing(t.Context(), TracingConfig{
				ServiceName:    "svc-race",
				Compression:    CompressionNone,
				SpanProcessors: []sdktrace.SpanProcessor{proc},
			})
			if h != nil {
				t.Fatal("expected nil tracing handle")
			}
			assertClosedErr(t, err, "initTracing")
			proc.mu.Lock()
			shut := proc.shut
			proc.mu.Unlock()
			if !shut {
				t.Fatal("expected newly created tracing handle to be shut down on race loss")
			}
			if otel.GetTracerProvider() != sentinelTP {
				t.Fatal("global tracer provider mutated on race loss")
			}
			if len(otel.GetTextMapPropagator().Fields()) != len(sentinelProp.Fields()) ||
				otel.GetTextMapPropagator().Fields()[0] != sentinelProp.Fields()[0] {
				t.Fatal("global propagator mutated on race loss")
			}
			c.mu.Lock()
			n := len(c.tracingHandles)
			c.mu.Unlock()
			if n != 0 {
				t.Fatalf("leaked %d tracing handles", n)
			}
		})

		t.Run("Tail", func(t *testing.T) {
			c := newOOClient(t, m0(t), nil)
			c.beforeRegister = func() { _ = c.Close() }
			h, err := c.LogQuery("").Tail(t.Context(), "", func(LogRecord) {}, TailOptions{Interval: time.Hour})
			if h != nil {
				t.Fatal("expected nil tail handle")
			}
			assertClosedErr(t, err, "logs.tail")
			c.mu.Lock()
			n := len(c.tails)
			c.mu.Unlock()
			if n != 0 {
				t.Fatalf("leaked %d tail handles", n)
			}
		})
	})

	t.Run("concurrent close and factory calls are race-free", func(t *testing.T) {
		m := newMock(t, nil)
		m.handle("POST /api/default/_search", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"hits":[]}`))
		})
		for range 8 {
			c := newOOClient(t, m.URL, nil)
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(5)
			go func() {
				defer wg.Done()
				<-start
				if _, err := c.NewLogClient("s", LogClientOptions{}); err != nil && !errors.Is(err, ErrCancelled) {
					t.Errorf("NewLogClient: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				if _, err := c.NewLogClientWith(newLtExporter(), LogClientOptions{}); err != nil && !errors.Is(err, ErrCancelled) {
					t.Errorf("NewLogClientWith: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				if _, err := c.InitTracing(t.Context(), TracingConfig{ServiceName: "svc", DisableSetGlobal: true, Compression: CompressionNone}); err != nil && !errors.Is(err, ErrCancelled) {
					t.Errorf("InitTracing: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				if _, err := c.LogQuery("").Tail(t.Context(), "", func(LogRecord) {}, TailOptions{Interval: time.Hour}); err != nil && !errors.Is(err, ErrCancelled) {
					t.Errorf("Tail: %v", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = c.Close()
			}()
			close(start)
			wg.Wait()
			_ = c.Close()

			c.mu.Lock()
			leaked := len(c.logClients) + len(c.tracingHandles) + len(c.tails)
			c.mu.Unlock()
			if leaked != 0 {
				t.Fatalf("leaked %d resources after concurrent close", leaked)
			}
		}
	})
}
