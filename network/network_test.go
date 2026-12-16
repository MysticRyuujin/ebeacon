package network

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/mysticryuujin/ebeacon/config"
	"github.com/mysticryuujin/ebeacon/debuglog"
	"github.com/mysticryuujin/ebeacon/upstream"
)

var netLabelSeq atomic.Uint64

func netID(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("net_%d_%s", netLabelSeq.Add(1), strings.ReplaceAll(t.Name(), "/", "_"))
}

func mustCfg(t *testing.T, id, upstream string, blocked []string) *config.Config {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "ebeacon.yaml")
	blockedYAML := "[]"
	if len(blocked) > 0 {
		var b strings.Builder
		b.WriteString("[\n")
		for i, p := range blocked {
			if i > 0 {
				b.WriteString(",\n")
			}
			b.WriteString(`        "` + strings.ReplaceAll(p, `"`, `\"`) + `"`)
		}
		b.WriteString("\n      ]")
		blockedYAML = b.String()
	}
	yaml := fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: u1
        url: %q
    routing:
      loadBalancing: round-robin
      stickySession: false
      blockedPaths: %s
    cache:
      enabled: false
`, id, upstream, blockedYAML)
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return cfg
}

func mustCfgText(t *testing.T, yaml string) *config.Config {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "ebeacon.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return cfg
}

func TestNetwork_BlockedPath_403(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, []string{`^/eth/v1/debug/.*`})

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/debug/something", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
}

func TestNetwork_BlockedPath_EnvelopeSubmission(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, []string{`^/eth/v[0-9]+/beacon/execution_payload_envelopes/?$`})

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes", http.StatusForbidden},
		{http.MethodPost, "/eth/v1/beacon/execution_payload_envelopes/", http.StatusForbidden},
		{http.MethodGet, "/eth/v1/beacon/execution_payload_envelopes/head", http.StatusOK},
	}
	for _, tt := range tests {
		req := httptest.NewRequest(tt.method, tt.path, strings.NewReader("{}"))
		rec := httptest.NewRecorder()
		n.ServeHTTP(rec, req)
		if rec.Code != tt.want {
			t.Errorf("%s %s: got %d want %d", tt.method, tt.path, rec.Code, tt.want)
		}
	}
}

func TestNetwork_BlockedPath_UncleanPathRejected(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, []string{`^/eth/v[0-9]+/debug/.*`})
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		target string
		want   int
	}{
		{"/eth/v1/node/%2e%2e/%2e%2e/v2/debug/beacon/states/head", http.StatusBadRequest},
		{"/eth/v1/node/%2e/version", http.StatusBadRequest},
		{"/eth%2F%2Fv2/debug/beacon/states/head", http.StatusBadRequest},
		{"/eth/v1/node/..;/..;/v2/debug/beacon/states/head", http.StatusBadRequest},
		{"/eth/v1/node/.;x/version", http.StatusBadRequest},
		{"/eth/v2/debug;x/beacon/states/head", http.StatusBadRequest},
		{"/eth/v1/node/%3B/version", http.StatusBadRequest},
		{"/u1/eth/v1/node/%2e%2e/%2e%2e/v2/debug/beacon/states/head", http.StatusBadRequest},
		{"/eth/v1/node/version", http.StatusOK},
		{"/eth/v1/node/version/", http.StatusOK},
	}
	for _, tt := range tests {
		hits.Store(0)
		req := httptest.NewRequest(http.MethodGet, tt.target, nil)
		rec := httptest.NewRecorder()
		n.ServeHTTP(rec, req)
		if rec.Code != tt.want {
			t.Errorf("%s: got %d want %d", tt.target, rec.Code, tt.want)
		}
		if tt.want == http.StatusBadRequest && hits.Load() != 0 {
			t.Errorf("%s: forwarded to upstream", tt.target)
		}
	}
}

func TestNetwork_Forward_OK(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/eth/v1/node/version" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"data":{"version":"ok"}}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Ebeacon-Upstream"); got != ObfuscateUpstreamID("u1") {
		t.Fatalf("X-Ebeacon-Upstream: got %q", got)
	}
}

func TestShouldTreatStatusAsPathError(t *testing.T) {
	tests := []struct {
		name       string
		apiPath    string
		statusCode int
		want       bool
	}{
		{name: "rewards 404", apiPath: "/eth/v1/beacon/rewards/attestations/{epoch}", statusCode: http.StatusNotFound, want: true},
		{name: "blob sidecars 405", apiPath: "/eth/v1/beacon/blob_sidecars/{block_id}", statusCode: http.StatusMethodNotAllowed, want: true},
		{name: "regular endpoint 404", apiPath: "/eth/v1/node/version", statusCode: http.StatusNotFound, want: false},
		{name: "rewards 500", apiPath: "/eth/v1/beacon/rewards/blocks/{block_id}", statusCode: http.StatusInternalServerError, want: false},
	}

	for _, tt := range tests {
		if got := shouldTreatStatusAsPathError(tt.apiPath, tt.statusCode); got != tt.want {
			t.Fatalf("%s: got %t want %t", tt.name, got, tt.want)
		}
	}
}

func TestNetwork_DebugLogging_LogsSwallowedUpstream500(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"upstream boom"}`))
	}))
	defer up.Close()

	logPath := filepath.Join(t.TempDir(), "debug.log")
	logger, closer, err := debuglog.New(config.DebugLoggingConfig{
		Enabled:      true,
		Path:         logPath,
		MaxSizeMB:    1,
		MaxBackups:   1,
		MaxBodyBytes: 4096,
	})
	if err != nil {
		t.Fatalf("debuglog.New: %v", err)
	}
	defer closer.Close() //nolint:errcheck
	prev := debuglog.SetDefault(logger)
	defer debuglog.SetDefault(prev)

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version?secret=shh", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}

	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	logged := string(data)
	if !strings.Contains(logged, `"kind":"upstream_attempt_failed"`) {
		t.Fatalf("expected upstream_attempt_failed log entry, got %s", logged)
	}
	if !strings.Contains(logged, `upstream boom`) {
		t.Fatalf("expected upstream response body in log, got %s", logged)
	}
	if strings.Contains(logged, `secret-token`) {
		t.Fatalf("authorization header was not redacted: %s", logged)
	}
	if strings.Contains(logged, `secret=shh`) {
		t.Fatalf("query secret was not redacted: %s", logged)
	}
}

func TestNetwork_EffectiveFailsafe_ValidatorOverrideMatchesCollectionAndItem(t *testing.T) {
	id := netID(t)
	cfg := mustCfgText(t, fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 300s }
failsafe:
  timeout: { duration: 30s }
  retry: { maxAttempts: 3, delay: 100ms, backoff: 2.0, jitter: 50ms, maxDelay: 5s }
  hedge: { delay: 500ms, maxCount: 1 }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: u1
        url: "http://127.0.0.1:5052"
    failsafeOverrides:
      - pathPattern: "^/eth/v1/beacon/states/[^/]+/validators(?:/[^/]+)?$"
        methods: [GET]
        failsafe:
          timeout: { duration: 300s }
          retry: { maxAttempts: 2 }
          hedge: { maxCount: 0 }
    routing:
      loadBalancing: round-robin
      stickySession: false
    cache:
      enabled: false
`, id))

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{
		"/eth/v1/beacon/states/head/validators",
		"/eth/v1/beacon/states/14027359/validators/1",
	} {
		fs := n.effectiveFailsafe(http.MethodGet, path)
		if fs.Timeout == nil || fs.Timeout.Duration != 300*time.Second {
			t.Fatalf("timeout for %s: got %#v", path, fs.Timeout)
		}
		if fs.Retry == nil || fs.Retry.MaxAttempts != 2 {
			t.Fatalf("retry for %s: got %#v", path, fs.Retry)
		}
		// The override set only maxAttempts; delay/backoff must be defaulted,
		// not left at zero (which would be a zero-spacing retry storm).
		if fs.Retry.Delay <= 0 || fs.Retry.Backoff < 1 {
			t.Fatalf("override retry for %s must be defaulted, got delay=%v backoff=%v",
				path, fs.Retry.Delay, fs.Retry.Backoff)
		}
		if fs.Hedge == nil || fs.Hedge.MaxCount != 0 {
			t.Fatalf("hedge for %s: got %#v", path, fs.Hedge)
		}
	}
}

func TestNetwork_NodeHealth_ClientScoped(t *testing.T) {
	id := netID(t)
	cfg := mustCfgText(t, fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: lh-1
        url: "http://127.0.0.1:1"
      - id: teku-1
        url: "http://127.0.0.1:2"
    routing:
      loadBalancing: round-robin
      stickySession: false
      clientRoutes:
        - pathPrefix: "/lighthouse/"
          upstreamId: client:lighthouse
    cache:
      enabled: false
`, id))

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range n.Pool().All() {
		switch u.ID {
		case "lh-1":
			u.SetClientType(upstream.ClientLighthouse)
			u.SetHealth(upstream.HealthDegraded)
		case "teku-1":
			u.SetClientType(upstream.ClientTeku)
			u.SetHealth(upstream.HealthUp)
		}
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/lighthouse/eth/v1/node/health", nil)
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("scoped health: got %d body %q", rec.Code, rec.Body.String())
	}

	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/eth/v1/node/health", nil)
	n.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("global health: got %d body %q", rec2.Code, rec2.Body.String())
	}
}

func TestNetwork_Healthz(t *testing.T) {
	id := netID(t)
	cfg := mustCfgText(t, fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: a
        url: "http://127.0.0.1:1"
      - id: b
        url: "http://127.0.0.1:2"
    routing:
      loadBalancing: round-robin
      stickySession: false
    cache:
      enabled: false
`, id))

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range n.Pool().All() {
		switch u.ID {
		case "a":
			u.SetHealth(upstream.HealthDegraded)
		case "b":
			u.SetHealth(upstream.HealthDown)
		}
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("degraded healthz: got %d body %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("content-type: got %q", got)
	}
	if got := rec.Body.String(); got != `{"status":"degraded","upstreams":2,"healthy":0,"degraded":1,"down":1}` {
		t.Fatalf("body: got %q", got)
	}

	for _, u := range n.Pool().All() {
		u.SetHealth(upstream.HealthDown)
	}

	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	n.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("down healthz: got %d body %q", rec2.Code, rec2.Body.String())
	}
	if got := rec2.Body.String(); got != `{"status":"down","upstreams":2,"healthy":0,"degraded":0,"down":2}` {
		t.Fatalf("body: got %q", got)
	}
}

func TestNetwork_Healthz_ClientScoped(t *testing.T) {
	// Two upstreams: one teku (healthy), one lighthouse (down).
	// /teku/healthz should report only the teku upstream.
	id := netID(t)
	cfg := mustCfgText(t, fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: teku-1
        url: "http://127.0.0.1:1"
      - id: lighthouse-1
        url: "http://127.0.0.1:2"
    routing:
      loadBalancing: round-robin
      stickySession: false
    cache:
      enabled: false
`, id))

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range n.Pool().All() {
		switch u.ID {
		case "teku-1":
			u.SetClientType(upstream.ClientTeku)
			u.SetHealth(upstream.HealthUp)
		case "lighthouse-1":
			u.SetClientType(upstream.ClientLighthouse)
			u.SetHealth(upstream.HealthDown)
		}
	}

	// /teku/healthz → scoped to teku upstream (healthy)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/teku/healthz", nil)
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("teku healthz: got %d body %q", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != `{"status":"ok","upstreams":1,"healthy":1,"degraded":0,"down":0}` {
		t.Fatalf("teku body: got %q", got)
	}

	// /lighthouse/healthz → scoped to lighthouse upstream (down)
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/lighthouse/healthz", nil)
	n.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("lighthouse healthz: got %d body %q", rec2.Code, rec2.Body.String())
	}
	if got := rec2.Body.String(); got != `{"status":"down","upstreams":1,"healthy":0,"degraded":0,"down":1}` {
		t.Fatalf("lighthouse body: got %q", got)
	}
}

func TestNetwork_Healthz_ClientRoute(t *testing.T) {
	// Client route configured via clientRoutes: /a/ → upstream "a".
	id := netID(t)
	cfg := mustCfgText(t, fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: a
        url: "http://127.0.0.1:1"
      - id: b
        url: "http://127.0.0.1:2"
    routing:
      loadBalancing: round-robin
      stickySession: false
      clientRoutes:
        - pathPrefix: "/a/"
          upstreamId: a
    cache:
      enabled: false
`, id))

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range n.Pool().All() {
		switch u.ID {
		case "a":
			u.SetHealth(upstream.HealthDegraded)
		case "b":
			u.SetHealth(upstream.HealthUp)
		}
	}

	// /a/healthz → scoped to upstream "a" (degraded)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/a/healthz", nil)
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("a healthz: got %d body %q", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != `{"status":"degraded","upstreams":1,"healthy":0,"degraded":1,"down":0}` {
		t.Fatalf("a body: got %q", got)
	}
}

func TestNetwork_AllUpstreamsFail_502(t *testing.T) {
	// Nothing listens on this port in practice for the test host.
	badURL := "http://127.0.0.1:1"
	id := netID(t)
	cfg := mustCfg(t, id, badURL, nil)

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: got %d %q", rec.Code, rec.Body.String())
	}
}

func TestEffectiveCacheTTL_FinalizedSlot(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	n.pool.UpdateFinalizedEpoch(100)

	// Path references slot 50 — finalized (50 <= 100*32).
	ttl := n.effectiveCacheTTL(time.Minute, "/eth/v2/beacon/blocks/50")
	if ttl != 0 {
		t.Fatalf("expected forever (0) for finalized slot, got %v", ttl)
	}

	// The checkpoint boundary slot itself is finalized...
	ttl = n.effectiveCacheTTL(time.Minute, "/eth/v2/beacon/blocks/3200")
	if ttl != 0 {
		t.Fatalf("expected forever (0) for checkpoint boundary slot, got %v", ttl)
	}

	// ...but the next slot is only justified and can still reorg.
	ttl = n.effectiveCacheTTL(time.Minute, "/eth/v2/beacon/blocks/3201")
	if ttl != time.Minute {
		t.Fatalf("expected policy TTL for slot past the checkpoint, got %v", ttl)
	}

	ttl2 := n.effectiveCacheTTL(time.Minute, "/eth/v2/beacon/blocks/999999999")
	if ttl2 != time.Minute {
		t.Fatalf("expected policy TTL for non-finalized slot, got %v", ttl2)
	}
}

func TestEffectiveCacheTTL_FinalizedEpoch(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	n.pool.UpdateFinalizedEpoch(100)

	ttl := n.effectiveCacheTTL(30*time.Second, "/eth/v1/beacon/rewards/attestations/98")
	if ttl != 0 {
		t.Fatalf("expected forever (0) for finalized epoch rewards, got %v", ttl)
	}

	// Rewards for epoch 99 depend on inclusions in epoch 100, which is not
	// yet fully finalized at checkpoint epoch 100.
	ttl = n.effectiveCacheTTL(30*time.Second, "/eth/v1/beacon/rewards/attestations/99")
	if ttl != 30*time.Second {
		t.Fatalf("expected policy TTL for epoch within finality window, got %v", ttl)
	}

	ttl2 := n.effectiveCacheTTL(30*time.Second, "/eth/v1/validator/duties/proposer/101")
	if ttl2 != 30*time.Second {
		t.Fatalf("expected policy TTL for non-finalized epoch, got %v", ttl2)
	}
}

func TestEffectiveCacheTTL_SlotsPerEpoch16(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].SlotsPerEpoch = 16 // Gnosis-style

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	n.pool.UpdateFinalizedEpoch(100) // finalized slot = 100*16 = 1600

	if ttl := n.effectiveCacheTTL(time.Minute, "/eth/v2/beacon/blocks/1600"); ttl != 0 {
		t.Fatalf("expected forever (0) for finalized slot 1600, got %v", ttl)
	}
	// Slot 3200 would be "finalized" under a hardcoded 32 slots/epoch, but on a
	// 16-slot chain it is far past the finalized checkpoint and can still reorg.
	if ttl := n.effectiveCacheTTL(time.Minute, "/eth/v2/beacon/blocks/3200"); ttl != time.Minute {
		t.Fatalf("expected policy TTL for non-finalized slot 3200 at 16 slots/epoch, got %v", ttl)
	}
	if ttl := n.effectiveCacheTTL(time.Minute, "/eth/v2/beacon/blocks/1601"); ttl != time.Minute {
		t.Fatalf("expected policy TTL for slot past the checkpoint, got %v", ttl)
	}
}

func TestEffectiveCacheTTL_EpochOverflowNotFinalized(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	n.pool.UpdateFinalizedEpoch(100)

	// A near-max epoch must not wrap (epoch+2 == 1) and be treated as finalized.
	path := "/eth/v1/beacon/rewards/attestations/18446744073709551615"
	if ttl := n.effectiveCacheTTL(30*time.Second, path); ttl != 30*time.Second {
		t.Fatalf("expected policy TTL for overflowing epoch, got %v", ttl)
	}
}

func TestEnsurePreferredUpstreamFirst_SkipsForkedPreferred(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfgText(t, fmt.Sprintf(`
logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: u1
        url: %q
      - id: u2
        url: %q
    cache: { enabled: false }
`, id, up.URL, up.URL))

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Make u2 forked: majority reports root-canon at the head slot, u2 differs.
	bc := n.pool.BlockCache()
	bc.AddBlock("u1", 100, "root-canon", "p99")
	bc.AddBlock("pad", 100, "root-canon", "p99")
	bc.AddBlock("u2", 100, "root-fork", "p99")
	if !bc.IsForked("u2") {
		t.Fatal("test setup: u2 should be forked")
	}

	ups := []*upstream.Upstream{n.pool.ByID("u1"), n.pool.ByID("u2")}
	got := ensurePreferredUpstreamFirst(n.pool, ups, "u2", 0)
	if got[0].ID != "u1" {
		t.Fatalf("forked preferred upstream was moved to front: head=%s", got[0].ID)
	}
}

func TestMergeFailsafe_DoesNotMutateOverride(t *testing.T) {
	t.Parallel()
	base := config.FailsafeConfig{Retry: &config.RetryConfig{MaxAttempts: 3, Delay: 100 * time.Millisecond, Backoff: 2.0}}
	override := config.FailsafeConfig{Retry: &config.RetryConfig{MaxAttempts: 1}}

	result := mergeFailsafe(base, override)

	if override.Retry.Delay != 0 || override.Retry.Backoff != 0 {
		t.Fatalf("mergeFailsafe mutated the shared override: delay=%v backoff=%v", override.Retry.Delay, override.Retry.Backoff)
	}
	if result.Retry.Delay != 100*time.Millisecond || result.Retry.Backoff != 2.0 {
		t.Fatalf("merged result not defaulted: delay=%v backoff=%v", result.Retry.Delay, result.Retry.Backoff)
	}
	if result.Retry == override.Retry {
		t.Fatal("merged result aliases the shared override pointer")
	}
}

func TestNetwork_StartStop(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/eth/v1/node/syncing":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"head_slot":"1","sync_distance":"0","is_syncing":false}}`))
		case "/eth/v1/beacon/states/head/finality_checkpoints":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"finalized":{"epoch":"0"}}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	// Short intervals so health loop runs quickly; cancel immediately after start.
	cfg.Health.CheckInterval = 50 * time.Millisecond
	cfg.Health.FinalityInterval = 50 * time.Millisecond

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	n.Start(ctx)
	time.Sleep(150 * time.Millisecond)
	cancel()
	time.Sleep(50 * time.Millisecond)
}

func TestCopyHeaders_DoNotMutateSource(t *testing.T) {
	srcReq := http.Header{
		"Connection":             []string{"keep-alive, X-Remove-Me"},
		"Authorization":          []string{"Bearer local-token"},
		"X-Api-Key":              []string{"premium-local-test-key"},
		"X-Ebeacon-Secret-Token": []string{"local-secret"},
		"X-Ebeacon-Test":         []string{"ok"},
		"X-Ebeacon-Use-Upstream": []string{"u1"},
		"X-Remove-Me":            []string{"connection-scoped"},
	}
	dstReq := http.Header{}
	copyEndToEndHeaders(dstReq, srcReq)
	if got := dstReq.Get("Connection"); got != "" {
		t.Fatalf("request hop-by-hop header copied: %q", got)
	}
	if got := dstReq.Get("X-Remove-Me"); got != "" {
		t.Fatalf("request header nominated by Connection was copied: %q", got)
	}
	if got := dstReq.Get("X-Ebeacon-Test"); got != "ok" {
		t.Fatalf("request header missing: %q", got)
	}
	if got := dstReq.Get("Authorization"); got != "" {
		t.Fatalf("request auth header copied upstream: %q", got)
	}
	if got := dstReq.Get("X-API-Key"); got != "" {
		t.Fatalf("request API key header copied upstream: %q", got)
	}
	if got := dstReq.Get("X-EBEACON-Secret-Token"); got != "" {
		t.Fatalf("request secret header copied upstream: %q", got)
	}
	if got := srcReq.Get("Connection"); got != "keep-alive, X-Remove-Me" {
		t.Fatalf("source request headers mutated: %q", got)
	}
	if got := srcReq.Get("Authorization"); got != "Bearer local-token" {
		t.Fatalf("source request auth header mutated: %q", got)
	}
	if got := srcReq.Get("X-API-Key"); got != "premium-local-test-key" {
		t.Fatalf("source request api key header mutated: %q", got)
	}
	if got := srcReq.Get("X-EBEACON-Secret-Token"); got != "local-secret" {
		t.Fatalf("source request secret header mutated: %q", got)
	}
	if got := srcReq.Get("X-Ebeacon-Use-Upstream"); got != "u1" {
		t.Fatalf("source request upstream directive mutated: %q", got)
	}

	srcResp := http.Header{
		"Transfer-Encoding":   []string{"chunked"},
		"Content-Type":        []string{"application/json"},
		"Connection":          []string{"X-Response-Internal"},
		"X-Response-Internal": []string{"remove"},
	}
	dstResp := http.Header{}
	copyEndToEndHeaders(dstResp, srcResp)
	if got := dstResp.Get("Transfer-Encoding"); got != "" {
		t.Fatalf("response hop-by-hop header copied: %q", got)
	}
	if got := dstResp.Get("X-Response-Internal"); got != "" {
		t.Fatalf("response header nominated by Connection was copied: %q", got)
	}
	if got := dstResp.Get("Content-Type"); got != "application/json" {
		t.Fatalf("response header missing: %q", got)
	}
	if got := srcResp.Get("Transfer-Encoding"); got != "chunked" {
		t.Fatalf("source response headers mutated: %q", got)
	}
}

func TestForward_TracksActiveConnectionsUntilBodyClose(t *testing.T) {
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"data":"ok"}`))
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-release
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	u := n.pool.ByID("u1")
	if u == nil {
		t.Fatal("expected upstream u1")
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	resp, _, err := n.forward(context.Background(), u, req, nil)
	if err != nil {
		t.Fatalf("forward: %v", err)
	}
	if got := u.ActiveConns(); got != 1 {
		t.Fatalf("active connections before close: got %d want 1", got)
	}

	close(release)
	_, _ = io.ReadAll(resp.Body)
	if err := resp.Body.Close(); err != nil {
		t.Fatalf("close body: %v", err)
	}
	if got := u.ActiveConns(); got != 0 {
		t.Fatalf("active connections after close: got %d want 0", got)
	}
}

func TestNetwork_JSONResponsesReturnedAsIs(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"version":"ok"}}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req1 := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec1 := httptest.NewRecorder()
	n.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first status: got %d body %q", rec1.Code, rec1.Body.String())
	}
	if got := rec1.Body.String(); got != `{"data":{"version":"ok"}}` {
		t.Fatalf("first body: got %q", got)
	}
	wantLen := fmt.Sprintf("%d", len([]byte(`{"data":{"version":"ok"}}`)))
	if got := rec1.Header().Get("Content-Length"); got != wantLen {
		t.Fatalf("first content-length: got %q want %q", got, wantLen)
	}

	req2 := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second status: got %d body %q", rec2.Code, rec2.Body.String())
	}
	if got := rec2.Header().Get("X-Ebeacon-Cache"); got != "HIT" {
		t.Fatalf("second request should be cache hit, got %q", got)
	}
	if got := rec2.Body.String(); got != `{"data":{"version":"ok"}}` {
		t.Fatalf("cached body: got %q", got)
	}
	if hits.Load() != 1 {
		t.Fatalf("upstream hits: got %d want 1", hits.Load())
	}
}

func TestNetwork_TruncatedUpstreamBodyReturns502(t *testing.T) {
	id := netID(t)
	cfg := mustCfg(t, id, "http://127.0.0.1:1", nil)

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	u := n.pool.ByID("u1")
	if u == nil {
		t.Fatal("expected upstream u1")
	}
	u.Client = &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        http.Header{"Content-Type": []string{"application/json"}},
			ContentLength: 32,
			Body: &partialReadCloser{
				payload: []byte(`{"data":{"version":"truncated`),
				err:     io.ErrUnexpectedEOF,
			},
		}, nil
	})}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), `{"data":{"version":"truncated`) {
		t.Fatalf("partial upstream body leaked to client: %q", rec.Body.String())
	}
	if got := rec.Header().Get("X-Ebeacon-Cache"); got != "" {
		t.Fatalf("unexpected cache header on truncated upstream response: %q", got)
	}
	if got := rec.Header().Get("X-Ebeacon-Upstream"); got != "" {
		t.Fatalf("unexpected upstream header on truncated upstream response: %q", got)
	}
	if body := strings.TrimSpace(rec.Body.String()); body != "bad gateway" {
		t.Fatalf("body: got %q want %q", body, "bad gateway")
	}
	if got := u.ActiveConns(); got != 0 {
		t.Fatalf("active connections after truncated read: got %d want 0", got)
	}
}

func TestNetwork_HedgePreservesWinningResponseBody(t *testing.T) {
	payload := `{"data":"` + strings.Repeat("x", 4096) + `"}`
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(payload[:32])); err != nil {
			return
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		time.Sleep(50 * time.Millisecond)
		_, _ = w.Write([]byte(payload[32:]))
	}))
	defer primary.Close()

	secondary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(250 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"secondary"}`))
	}))
	defer secondary.Close()

	id := netID(t)
	cfg := mustCfg(t, id, primary.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "u1", URL: primary.URL},
		{ID: "u2", URL: secondary.URL},
	}
	cfg.Failsafe.Hedge = &config.HedgeConfig{Delay: 10 * time.Millisecond, MaxCount: 1}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != payload {
		t.Fatalf("body length: got %d want %d", len(got), len(payload))
	}
	if got := rec.Header().Get("X-Ebeacon-Upstream"); got != ObfuscateUpstreamID("u1") {
		t.Fatalf("X-Ebeacon-Upstream: got %q want %q", got, ObfuscateUpstreamID("u1"))
	}
}

func TestNetwork_OctetStreamResponsesStayByteExact(t *testing.T) {
	want := []byte{0x00, 0x01, 0x02, 0x03, 0xff}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(want)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true
	cfg.Networks[0].Cache.Policies = []config.CachePolicy{
		{
			Pattern: `^/eth/v1/beacon/blobs/\d+$`,
			TTL:     time.Minute,
		},
	}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req1 := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/123", nil)
	req1.Header.Set("Accept", "application/octet-stream")
	rec1 := httptest.NewRecorder()
	n.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first status: got %d", rec1.Code)
	}
	if !bytes.Equal(rec1.Body.Bytes(), want) {
		t.Fatalf("first body changed: got %v want %v", rec1.Body.Bytes(), want)
	}
	if got := rec1.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Fatalf("content-type: got %q", got)
	}

	req2 := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/123", nil)
	req2.Header.Set("Accept", "application/octet-stream")
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, req2)
	if got := rec2.Header().Get("X-Ebeacon-Cache"); got != "HIT" {
		t.Fatalf("expected cache hit for octet-stream, got %q", got)
	}
	if !bytes.Equal(rec2.Body.Bytes(), want) {
		t.Fatalf("cached body changed: got %v want %v", rec2.Body.Bytes(), want)
	}
}

func TestNetwork_GlobalRateLimit_Header(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`ok`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.RateLimiting.Global = &config.RateLimitConfig{Limit: 1, Burst: 1}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	rec1 := httptest.NewRecorder()
	n.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil))
	if rec1.Code != http.StatusOK {
		t.Fatalf("first status: got %d", rec1.Code)
	}

	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil))
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("second status: got %d", rec2.Code)
	}
	if got := rec2.Header().Get("X-Ebeacon-Rate-Limited"); got != "global" {
		t.Fatalf("rate-limited header: got %q", got)
	}
}

func TestNetwork_ClientRouteByDetectedClientType(t *testing.T) {
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"version":"from-a"}}`))
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"version":"from-b"}}`))
	}))
	defer b.Close()

	id := netID(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "ebeacon.yaml")
	yaml := fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: a
        url: %q
      - id: b
        url: %q
    routing:
      loadBalancing: round-robin
      stickySession: false
      clientRoutes:
        - pathPrefix: "/teku/"
          upstreamId: "client:teku"
    cache:
      enabled: false
`, id, a.URL, b.URL)
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Pool().ByID("b").SetClientType("teku")

	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/teku/eth/v1/node/version", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "from-b") {
		t.Fatalf("expected client:teku route to upstream b, body %q", rec.Body.String())
	}
}

func TestNetwork_AutoDetectedPathSelectorByClientType(t *testing.T) {
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"version":"from-a"}}`))
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"version":"from-b"}}`))
	}))
	defer b.Close()

	id := netID(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "ebeacon.yaml")
	yaml := fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: a
        url: %q
      - id: b
        url: %q
    routing:
      loadBalancing: round-robin
      stickySession: false
    cache:
      enabled: false
`, id, a.URL, b.URL)
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Pool().ByID("b").SetClientType("teku")

	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/teku/eth/v1/node/version", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "from-b") {
		t.Fatalf("expected auto-detected teku selector to reach upstream b, body %q", rec.Body.String())
	}
	if got := rec.Header().Get("X-Ebeacon-Upstream"); got != ObfuscateUpstreamID("b") {
		t.Fatalf("upstream header: got %q want %q", got, ObfuscateUpstreamID("b"))
	}
}

func TestNetwork_MultiplexDeduplicatesConcurrentGET(t *testing.T) {
	var upstreamHits atomic.Int32
	start := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		<-start
		time.Sleep(20 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"version":"ok"}}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	const parallel = 8
	var wg sync.WaitGroup
	wg.Add(parallel)
	errs := make(chan error, parallel)
	for i := 0; i < parallel; i++ {
		go func() {
			defer wg.Done()
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
			n.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				errs <- fmt.Errorf("status %d", rec.Code)
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}

	if hits := upstreamHits.Load(); hits != 1 {
		t.Fatalf("expected one upstream call via multiplexing, got %d", hits)
	}
}

func TestNetwork_PreservesEthHeadersAndClientType(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Eth-Consensus-Version", "deneb")
		_, _ = w.Write([]byte(`{"data":{"version":"ok"}}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Pool().ByID("u1").SetClientType("lighthouse")

	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil))
	if got := rec.Header().Get("Eth-Consensus-Version"); got != "deneb" {
		t.Fatalf("Eth-Consensus-Version not preserved, got %q", got)
	}
	if got := rec.Header().Get("X-Ebeacon-Client-Type"); got != "lighthouse" {
		t.Fatalf("X-Ebeacon-Client-Type: got %q", got)
	}
}

func TestNetwork_GzipDecompressAndRecompress(t *testing.T) {
	payload := `{"data":"` + strings.Repeat("x", 2200) + `"}`
	var gzBuf bytes.Buffer
	gzWriter := gzip.NewWriter(&gzBuf)
	if _, err := gzWriter.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	if err := gzWriter.Close(); err != nil {
		t.Fatal(err)
	}

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gzBuf.Bytes())
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("expected gzip response, got %q", got)
	}

	gr, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
	if err != nil {
		t.Fatalf("read gzip response: %v", err)
	}
	out, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("decompress response: %v", err)
	}
	if err := gr.Close(); err != nil {
		t.Fatalf("close gzip response: %v", err)
	}
	if !strings.Contains(string(out), strings.Repeat("x", 2000)) {
		t.Fatalf("unexpected decompressed payload length=%d", len(out))
	}
}

func TestNetwork_GzipUpstreamPlainClientReturnsPlainBody(t *testing.T) {
	payload := `{"data":"` + strings.Repeat("x", 2200) + `"}`
	var gzBuf bytes.Buffer
	gzWriter := gzip.NewWriter(&gzBuf)
	if _, err := gzWriter.Write([]byte(payload)); err != nil {
		t.Fatal(err)
	}
	if err := gzWriter.Close(); err != nil {
		t.Fatal(err)
	}

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gzBuf.Bytes())
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("expected plain response, got content-encoding %q", got)
	}
	if got := rec.Body.String(); got != payload {
		t.Fatalf("body mismatch: got %d want %d", len(got), len(payload))
	}
	if got := rec.Header().Get("Content-Length"); got != fmt.Sprintf("%d", len(payload)) {
		t.Fatalf("content-length: got %q want %d", got, len(payload))
	}
}

func TestNetwork_PlainLargeResponseCompressedForGzipClient(t *testing.T) {
	payload := `{"data":"` + strings.Repeat("x", 2200) + `"}`
	var acceptEncoding string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acceptEncoding = r.Header.Get("Accept-Encoding")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(payload))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
	if acceptEncoding != "gzip" {
		t.Fatalf("upstream accept-encoding: got %q want %q", acceptEncoding, "gzip")
	}
	if got := rec.Header().Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("expected gzip response, got %q", got)
	}
	if got := gunzipString(t, rec.Body.Bytes()); got != payload {
		t.Fatalf("gunzip body mismatch: got %d want %d", len(got), len(payload))
	}
}

func TestNetwork_SmallPlainResponseNotCompressedForGzipClient(t *testing.T) {
	payload := `{"data":"small"}`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(payload))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("small response should stay plain, got %q", got)
	}
	if got := rec.Body.String(); got != payload {
		t.Fatalf("body: got %q want %q", got, payload)
	}
}

func TestNetwork_CachedLargeResponseCompressedForGzipClient(t *testing.T) {
	var hits atomic.Int32
	payload := `{"data":"` + strings.Repeat("x", 2200) + `"}`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(payload))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req1 := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec1 := httptest.NewRecorder()
	n.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first status: got %d", rec1.Code)
	}
	if got := rec1.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("first response should stay plain, got %q", got)
	}
	if got := rec1.Body.String(); got != payload {
		t.Fatalf("first body mismatch: got %d want %d", len(got), len(payload))
	}

	req2 := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req2.Header.Set("Accept-Encoding", "gzip")
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second status: got %d", rec2.Code)
	}
	if got := rec2.Header().Get("X-Ebeacon-Cache"); got != "HIT" {
		t.Fatalf("second request should be cache hit, got %q", got)
	}
	if got := rec2.Header().Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("cached large response should be recompressed, got %q", got)
	}
	if got := gunzipString(t, rec2.Body.Bytes()); got != payload {
		t.Fatalf("cached gunzip body mismatch: got %d want %d", len(got), len(payload))
	}
	if hits.Load() != 1 {
		t.Fatalf("expected one upstream hit, got %d", hits.Load())
	}
}

func TestNetwork_CachedOctetStreamNotGzippedEvenIfClientAcceptsGzip(t *testing.T) {
	var hits atomic.Int32
	want := bytes.Repeat([]byte{0xab, 0xcd, 0xef, 0x42}, 600)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(want)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true
	cfg.Networks[0].Cache.Policies = []config.CachePolicy{{
		Pattern: `^/eth/v1/beacon/blobs/\d+$`,
		TTL:     time.Minute,
	}}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req1 := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/123", nil)
	req1.Header.Set("Accept", "application/octet-stream")
	rec1 := httptest.NewRecorder()
	n.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first status: got %d", rec1.Code)
	}
	if !bytes.Equal(rec1.Body.Bytes(), want) {
		t.Fatalf("first body changed: got %d want %d", len(rec1.Body.Bytes()), len(want))
	}

	// Second request: same SSZ key, client also sends Accept-Encoding: gzip.
	// The proxy must NOT gzip SSZ responses — binary payloads compress poorly
	// and CL clients expect raw bytes without a transport re-encoding step.
	req2 := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/123", nil)
	req2.Header.Set("Accept", "application/octet-stream")
	req2.Header.Set("Accept-Encoding", "gzip")
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second status: got %d", rec2.Code)
	}
	if got := rec2.Header().Get("X-Ebeacon-Cache"); got != "HIT" {
		t.Fatalf("second request should be cache hit, got %q", got)
	}
	if got := rec2.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Fatalf("content-type: got %q", got)
	}
	if got := rec2.Header().Get("Content-Encoding"); got != "" {
		t.Fatalf("Content-Encoding should be empty for SSZ, got %q", got)
	}
	if !bytes.Equal(rec2.Body.Bytes(), want) {
		t.Fatalf("cached binary body mismatch: got %d want %d", len(rec2.Body.Bytes()), len(want))
	}
	if hits.Load() != 1 {
		t.Fatalf("expected one upstream hit, got %d", hits.Load())
	}
}

func TestNetwork_JSONAndOctetStreamCacheStaySeparate(t *testing.T) {
	var jsonHits atomic.Int32
	var binaryHits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Accept"), "application/octet-stream") {
			binaryHits.Add(1)
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write([]byte{0x01, 0x02, 0x03, 0x04})
			return
		}
		jsonHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"json"}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true
	cfg.Networks[0].Cache.Policies = []config.CachePolicy{{
		Pattern: `^/eth/v1/beacon/blobs/\d+$`,
		TTL:     time.Minute,
	}}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	binaryReq := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/456", nil)
	binaryReq.Header.Set("Accept", "application/octet-stream")
	binaryRec := httptest.NewRecorder()
	n.ServeHTTP(binaryRec, binaryReq)
	if binaryRec.Code != http.StatusOK {
		t.Fatalf("binary status: got %d", binaryRec.Code)
	}

	jsonReq := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/456", nil)
	jsonRec := httptest.NewRecorder()
	n.ServeHTTP(jsonRec, jsonReq)
	if jsonRec.Code != http.StatusOK {
		t.Fatalf("json status: got %d", jsonRec.Code)
	}
	if got := jsonRec.Header().Get("X-Ebeacon-Cache"); got != "" {
		t.Fatalf("json response should not reuse octet-stream cache entry, got %q", got)
	}
	if got := jsonRec.Body.String(); got != `{"data":"json"}` {
		t.Fatalf("json body: got %q", got)
	}
	if binaryHits.Load() != 1 {
		t.Fatalf("binary hits: got %d want 1", binaryHits.Load())
	}
	if jsonHits.Load() != 1 {
		t.Fatalf("json hits: got %d want 1", jsonHits.Load())
	}
}

func TestBuildCacheKey_DropsNoisyNodeQueryParams(t *testing.T) {
	u := &url.URL{Path: "/eth/v1/node/peers", RawQuery: "fuzz=123&abc=456"}
	req := &http.Request{Method: http.MethodGet, URL: u}

	k1 := buildCacheKey("mainnet", req, "")
	u.RawQuery = "fuzz=999"
	k2 := buildCacheKey("mainnet", req, "")

	if k1 != k2 {
		t.Fatalf("expected equivalent cache keys for noisy peers query, got %q and %q", k1, k2)
	}
}

func TestBuildCacheKey_PeersKeepsStateAndDirectionFilters(t *testing.T) {
	u := &url.URL{Path: "/eth/v1/node/peers", RawQuery: "state=connected"}
	req := &http.Request{Method: http.MethodGet, URL: u}

	connected := buildCacheKey("mainnet", req, "")
	u.RawQuery = "state=disconnected"
	disconnected := buildCacheKey("mainnet", req, "")
	if connected == disconnected {
		t.Fatalf("peers state filter must produce distinct cache keys, both %q", connected)
	}

	u.RawQuery = "state=connected&state=connecting&direction=inbound&fuzz=1"
	multi1 := buildCacheKey("mainnet", req, "")
	u.RawQuery = "direction=inbound&state=connected&state=connecting&fuzz=2"
	multi2 := buildCacheKey("mainnet", req, "")
	if multi1 != multi2 {
		t.Fatalf("noise must still be dropped and multi-valued filters kept: %q vs %q", multi1, multi2)
	}
	if multi1 == connected {
		t.Fatal("multi-valued filters must be part of the cache key")
	}
}

func TestNetwork_InvalidGzipUpstreamBodyFails(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write([]byte("this is not gzip"))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil))

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("mislabeled gzip body must fail as an upstream error, not be forwarded corrupt: got %d body %q",
			rec.Code, rec.Body.String())
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type partialReadCloser struct {
	payload []byte
	err     error
	read    bool
}

func (p *partialReadCloser) Read(dst []byte) (int, error) {
	if p.read {
		return 0, io.EOF
	}
	p.read = true
	n := copy(dst, p.payload)
	return n, p.err
}

func (p *partialReadCloser) Close() error {
	return nil
}

func TestBuildCacheKey_KeepsQueryForOtherEndpoints(t *testing.T) {
	u := &url.URL{Path: "/eth/v1/beacon/states/head/validators", RawQuery: "status=active"}
	req := &http.Request{Method: http.MethodGet, URL: u}

	k1 := buildCacheKey("mainnet", req, "")
	u.RawQuery = "status=pending"
	k2 := buildCacheKey("mainnet", req, "")

	if k1 == k2 {
		t.Fatalf("expected different cache keys for meaningful query args, got %q", k1)
	}
}

func TestBuildCacheKey_IncludesSelectorScope(t *testing.T) {
	u := &url.URL{Path: "/eth/v1/node/version"}
	req := &http.Request{Method: http.MethodGet, URL: u}

	genericKey := buildCacheKey("mainnet", req, "")
	clientKey := buildCacheKey("mainnet", req, "client:nimbus")

	if genericKey == clientKey {
		t.Fatalf("expected selector-scoped cache key to differ, got %q", genericKey)
	}
}

func TestDedupKey_IncludesSelectorScope(t *testing.T) {
	u := &url.URL{Path: "/eth/v1/node/version"}

	genericKey := dedupKey("mainnet", http.MethodGet, u, nil, "", false)
	clientKey := dedupKey("mainnet", http.MethodGet, u, nil, "client:nimbus", false)

	if genericKey == clientKey {
		t.Fatalf("expected selector-scoped dedup key to differ, got %q", genericKey)
	}
}

func TestDedupKey_IncludesAcceptRepresentation(t *testing.T) {
	u := &url.URL{Path: "/eth/v2/beacon/blocks/12345"}

	jsonKey := dedupKey("mainnet", http.MethodGet, u, nil, "", false)
	sszKey := dedupKey("mainnet", http.MethodGet, u, nil, "", true)

	if jsonKey == sszKey {
		t.Fatalf("SSZ and JSON requests must not share a dedup key, got %q", jsonKey)
	}
}

func TestAcceptPrefersSSZ(t *testing.T) {
	t.Parallel()
	tests := []struct {
		accept string
		want   bool
	}{
		{"", false},
		{"application/octet-stream", true},
		{"Application/Octet-Stream", true},
		{"application/json", false},
		{"application/octet-stream;q=1.0,application/json;q=0.9", true},
		{"application/octet-stream; q=1.0, application/json; q=0.9", true},
		{"application/json;q=1.0,application/octet-stream;q=0.9", false},
		{"application/octet-stream;q=0", false},
		{"*/*", false},
		{"application/*", false},
		{"application/octet-stream, application/json", false},
		{"application/octet-stream;q=0.5, */*;q=0.1", true},
		{"text/html", false},
		{"application/octet-stream;q=garbage", true},
	}
	for _, tt := range tests {
		if got := acceptPrefersSSZ(tt.accept); got != tt.want {
			t.Errorf("acceptPrefersSSZ(%q) = %v, want %v", tt.accept, got, tt.want)
		}
	}
}

func TestNetwork_POSTIsNotCached(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"version":"ok"}}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req1 := httptest.NewRequest(http.MethodPost, "/eth/v1/node/version", nil)
	rec1 := httptest.NewRecorder()
	n.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first status: got %d body %q", rec1.Code, rec1.Body.String())
	}
	if got := rec1.Header().Get("X-Ebeacon-Cache"); got != "" {
		t.Fatalf("first POST should not be cache hit, got %q", got)
	}

	req2 := httptest.NewRequest(http.MethodPost, "/eth/v1/node/version", nil)
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("second status: got %d body %q", rec2.Code, rec2.Body.String())
	}
	if got := rec2.Header().Get("X-Ebeacon-Cache"); got != "" {
		t.Fatalf("second POST should not be cache hit, got %q", got)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 upstream hits for uncached POST, got %d", hits.Load())
	}
}

func TestNetwork_HEADIsNotCached_CurrentBehavior(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req1 := httptest.NewRequest(http.MethodHead, "/eth/v1/node/version", nil)
	rec1 := httptest.NewRecorder()
	n.ServeHTTP(rec1, req1)
	req2 := httptest.NewRequest(http.MethodHead, "/eth/v1/node/version", nil)
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, req2)

	if got := rec2.Header().Get("X-Ebeacon-Cache"); got != "" {
		t.Fatalf("HEAD should not be cache hit under current behavior, got %q", got)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 upstream hits for uncached HEAD, got %d", hits.Load())
	}
}

func TestNetwork_Non2xxResponsesAreNotCached(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		http.NotFound(w, r)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req1 := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec1 := httptest.NewRecorder()
	n.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusNotFound {
		t.Fatalf("first status: got %d", rec1.Code)
	}

	req2 := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusNotFound {
		t.Fatalf("second status: got %d", rec2.Code)
	}
	if got := rec2.Header().Get("X-Ebeacon-Cache"); got != "" {
		t.Fatalf("non-2xx response should not be cache hit, got %q", got)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 upstream hits for uncached non-2xx, got %d", hits.Load())
	}
}

func TestNetwork_Upstream4xxReturnedWithoutRetry(t *testing.T) {
	tests := []struct {
		name   string
		status int
	}{
		{name: "not_found", status: http.StatusNotFound},
		{name: "too_many_requests", status: http.StatusTooManyRequests},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var primaryHits atomic.Int32
			var backupHits atomic.Int32
			primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				primaryHits.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(`{"error":"primary"}`))
			}))
			defer primary.Close()

			backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				backupHits.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"data":"backup"}`))
			}))
			defer backup.Close()

			id := netID(t)
			cfg := mustCfg(t, id, primary.URL, nil)
			cfg.Networks[0].Upstreams = []config.UpstreamConfig{
				{ID: "u1", URL: primary.URL},
				{ID: "u2", URL: backup.URL},
			}
			cfg.Failsafe.Retry = &config.RetryConfig{MaxAttempts: 2, Delay: time.Millisecond, Backoff: 1, MaxDelay: time.Millisecond}

			n, err := New(&cfg.Networks[0], cfg)
			if err != nil {
				t.Fatal(err)
			}

			req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
			req.Header.Set("X-Ebeacon-Use-Upstream", "u1")
			rec := httptest.NewRecorder()
			n.ServeHTTP(rec, req)

			if rec.Code != tt.status {
				t.Fatalf("status: got %d want %d", rec.Code, tt.status)
			}
			if got := rec.Header().Get("X-Ebeacon-Upstream"); got != ObfuscateUpstreamID("u1") {
				t.Fatalf("X-Ebeacon-Upstream: got %q want %q", got, ObfuscateUpstreamID("u1"))
			}
			if got := strings.TrimSpace(rec.Body.String()); got != `{"error":"primary"}` {
				t.Fatalf("body: got %q", got)
			}
			if primaryHits.Load() != 1 {
				t.Fatalf("primary hits: got %d want 1", primaryHits.Load())
			}
			if backupHits.Load() != 0 {
				t.Fatalf("backup hits: got %d want 0", backupHits.Load())
			}
		})
	}
}

func TestNetwork_SelectedUpstreamUnavailableReturns503(t *testing.T) {
	var backupHits atomic.Int32
	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"backup"}`))
	}))
	defer backup.Close()

	id := netID(t)
	cfg := mustCfg(t, id, backup.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "u1", URL: "http://127.0.0.1:1"},
		{ID: "u2", URL: backup.URL},
	}
	cfg.Failsafe.Retry = &config.RetryConfig{MaxAttempts: 2, Delay: time.Millisecond, Backoff: 1, MaxDelay: time.Millisecond}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.Header.Set("X-Ebeacon-Use-Upstream", "u1")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
	if backupHits.Load() != 0 {
		t.Fatalf("backup hits: got %d want 0", backupHits.Load())
	}
	if got := rec.Header().Get("X-Ebeacon-Upstream"); got != "" {
		t.Fatalf("unexpected upstream header: %q", got)
	}
	if body := strings.TrimSpace(rec.Body.String()); body != "selected upstream unavailable" {
		t.Fatalf("body: got %q", body)
	}
}

func TestNetwork_Upstream5xxRetriesToBackup(t *testing.T) {
	var primaryHits atomic.Int32
	var backupHits atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"primary"}`))
	}))
	defer primary.Close()

	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"backup"}`))
	}))
	defer backup.Close()

	id := netID(t)
	cfg := mustCfg(t, id, primary.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "u1", URL: primary.URL},
		{ID: "u2", URL: backup.URL},
	}
	cfg.Failsafe.Retry = &config.RetryConfig{MaxAttempts: 2, Delay: time.Millisecond, Backoff: 1, MaxDelay: time.Millisecond}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Ebeacon-Upstream"); got != ObfuscateUpstreamID("u2") {
		t.Fatalf("X-Ebeacon-Upstream: got %q want %q", got, ObfuscateUpstreamID("u2"))
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"data":"backup"}` {
		t.Fatalf("body: got %q", got)
	}
	if primaryHits.Load() != 1 {
		t.Fatalf("primary hits: got %d want 1", primaryHits.Load())
	}
	if backupHits.Load() != 1 {
		t.Fatalf("backup hits: got %d want 1", backupHits.Load())
	}
}

func TestNetwork_SelectedUpstream5xxReturnedWithoutRetry(t *testing.T) {
	var primaryHits atomic.Int32
	var backupHits atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"primary"}`))
	}))
	defer primary.Close()

	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"backup"}`))
	}))
	defer backup.Close()

	id := netID(t)
	cfg := mustCfg(t, id, primary.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "u1", URL: primary.URL},
		{ID: "u2", URL: backup.URL},
	}
	cfg.Failsafe.Retry = &config.RetryConfig{MaxAttempts: 2, Delay: time.Millisecond, Backoff: 1, MaxDelay: time.Millisecond}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.Header.Set("X-Ebeacon-Use-Upstream", "u1")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Ebeacon-Upstream"); got != ObfuscateUpstreamID("u1") {
		t.Fatalf("X-Ebeacon-Upstream: got %q want %q", got, ObfuscateUpstreamID("u1"))
	}
	if got := strings.TrimSpace(rec.Body.String()); got != `{"error":"primary"}` {
		t.Fatalf("body: got %q", got)
	}
	if primaryHits.Load() != 1 {
		t.Fatalf("primary hits: got %d want 1", primaryHits.Load())
	}
	if backupHits.Load() != 0 {
		t.Fatalf("backup hits: got %d want 0", backupHits.Load())
	}
}

func TestNetwork_All5xxResponsesBecome502(t *testing.T) {
	var primaryHits atomic.Int32
	var backupHits atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`primary failed`))
	}))
	defer primary.Close()

	backup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`backup failed`))
	}))
	defer backup.Close()

	id := netID(t)
	cfg := mustCfg(t, id, primary.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "u1", URL: primary.URL},
		{ID: "u2", URL: backup.URL},
	}
	cfg.Failsafe.Retry = &config.RetryConfig{MaxAttempts: 2, Delay: time.Millisecond, Backoff: 1, MaxDelay: time.Millisecond}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Ebeacon-Upstream"); got != "" {
		t.Fatalf("unexpected upstream header: %q", got)
	}
	if body := strings.TrimSpace(rec.Body.String()); body != "bad gateway" {
		t.Fatalf("body: got %q want %q", body, "bad gateway")
	}
	if primaryHits.Load() != 1 {
		t.Fatalf("primary hits: got %d want 1", primaryHits.Load())
	}
	if backupHits.Load() != 1 {
		t.Fatalf("backup hits: got %d want 1", backupHits.Load())
	}
}

func TestNetwork_HeaderSelectorByClientTypeDoesNotReuseDefaultCache(t *testing.T) {
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"version":"from-a"}}`))
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"version":"from-b"}}`))
	}))
	defer b.Close()

	id := netID(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "ebeacon.yaml")
	yaml := fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: a
        url: %q
        priority: 0
      - id: b
        url: %q
        priority: 1
    routing:
      loadBalancing: round-robin
      stickySession: false
    cache:
      enabled: true
`, id, a.URL, b.URL)
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Pool().ByID("b").SetClientType("teku")

	defaultRec := httptest.NewRecorder()
	n.ServeHTTP(defaultRec, httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil))
	if defaultRec.Code != http.StatusOK {
		t.Fatalf("default status %d body %q", defaultRec.Code, defaultRec.Body.String())
	}
	if !strings.Contains(defaultRec.Body.String(), "from-a") {
		t.Fatalf("default body %q", defaultRec.Body.String())
	}

	selectedReq := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	selectedReq.Header.Set("X-Ebeacon-Use-Upstream", "client:teku")
	selectedRec := httptest.NewRecorder()
	n.ServeHTTP(selectedRec, selectedReq)
	if selectedRec.Code != http.StatusOK {
		t.Fatalf("selected status %d body %q", selectedRec.Code, selectedRec.Body.String())
	}
	if !strings.Contains(selectedRec.Body.String(), "from-b") {
		t.Fatalf("selected body %q", selectedRec.Body.String())
	}
	if got := selectedRec.Header().Get("X-Ebeacon-Cache"); got == "HIT" {
		t.Fatalf("selected client-type request should not reuse generic cache entry, got %q", got)
	}

	selectedHitReq := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	selectedHitReq.Header.Set("X-Ebeacon-Use-Upstream", "client:teku")
	selectedHitRec := httptest.NewRecorder()
	n.ServeHTTP(selectedHitRec, selectedHitReq)
	if got := selectedHitRec.Header().Get("X-Ebeacon-Cache"); got != "HIT" {
		t.Fatalf("expected selected client-type cache hit, got %q", got)
	}
	if !strings.Contains(selectedHitRec.Body.String(), "from-b") {
		t.Fatalf("selected hit body %q", selectedHitRec.Body.String())
	}
}

// TestNetwork_UseUpstreamHeaderBareClientType verifies that sending
// X-EBEACON-Use-Upstream: lighthouse (no "client:" prefix) routes to upstreams
// by client type, matching the behaviour of the path-based /lighthouse/eth/v1/...
// selector.
func TestNetwork_UseUpstreamHeaderBareClientType(t *testing.T) {
	var lighthouseHits, tekuHits atomic.Int32
	lh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lighthouseHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"version":"lighthouse"}}`))
	}))
	defer lh.Close()
	teku := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tekuHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"version":"teku"}}`))
	}))
	defer teku.Close()

	id := netID(t)
	cfg := mustCfg(t, id, lh.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "lh", URL: lh.URL},
		{ID: "tk", URL: teku.URL},
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Pool().ByID("lh").SetClientType("lighthouse")
	n.Pool().ByID("tk").SetClientType("teku")

	// Bare "lighthouse" header should route to the lighthouse upstream, not 503.
	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.Header.Set("X-Ebeacon-Use-Upstream", "lighthouse")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "lighthouse") {
		t.Fatalf("expected lighthouse response, got %q", rec.Body.String())
	}
	if lighthouseHits.Load() != 1 {
		t.Fatalf("lighthouse hits: got %d want 1", lighthouseHits.Load())
	}
	if tekuHits.Load() != 0 {
		t.Fatalf("teku hits: got %d want 0", tekuHits.Load())
	}

	// "client:lighthouse" explicit prefix should behave identically.
	req2 := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req2.Header.Set("X-Ebeacon-Use-Upstream", "client:lighthouse")
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("client: prefix status: got %d body %q", rec2.Code, rec2.Body.String())
	}
	if lighthouseHits.Load() != 2 {
		t.Fatalf("lighthouse hits after client: prefix: got %d want 2", lighthouseHits.Load())
	}
}

func gunzipString(t *testing.T, payload []byte) string {
	t.Helper()
	gr, err := gzip.NewReader(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("read gzip response: %v", err)
	}
	out, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("decompress response: %v", err)
	}
	if err := gr.Close(); err != nil {
		t.Fatalf("close gzip response: %v", err)
	}
	return string(out)
}

func TestPathHasNamedSlotID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		path string
		want bool
	}{
		// bare /headers implies head
		{"/eth/v1/beacon/headers", true},
		// named block IDs
		{"/eth/v1/beacon/headers/head", true},
		{"/eth/v1/beacon/headers/finalized", true},
		{"/eth/v1/beacon/headers/justified", true},
		{"/eth/v2/beacon/blocks/head", true},
		{"/eth/v1/beacon/blobs/head", true},
		{"/eth/v1/beacon/blob_sidecars/head", true},
		{"/eth/v1/beacon/blinded_blocks/finalized", true},
		{"/eth/v1/beacon/states/head/validators", true},
		{"/eth/v1/beacon/states/finalized/root", true},
		{"/eth/v1/beacon/states/justified/finality_checkpoints", true},
		// numeric slot IDs — not named
		{"/eth/v1/beacon/headers/12345", false},
		{"/eth/v1/beacon/blocks/12345", false},
		{"/eth/v1/beacon/blobs/12345", false},
		{"/eth/v1/beacon/states/12345/validators", false},
		// genesis is not in the named set (it's a known constant, handled separately)
		{"/eth/v1/beacon/headers/genesis", false},
		// unrelated paths
		{"/eth/v1/node/syncing", false},
		{"/eth/v1/config/genesis", false},
		{"/eth/v1/validator/duties/proposer/123", false},
	}
	for _, tt := range tests {
		if got := pathHasNamedSlotID(tt.path); got != tt.want {
			t.Errorf("pathHasNamedSlotID(%q) = %v, want %v", tt.path, got, tt.want)
		}
	}
}

func TestEffectiveCacheTTL_SlotAlignment(t *testing.T) {
	t.Parallel()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)

	// Build a network with genesisTime set to mainnet genesis.
	cfgWith := mustCfgText(t, fmt.Sprintf(`
logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    genesisTime: 1606824023
    upstreams:
      - id: u1
        url: %q
    cache: { enabled: false }
`, id, up.URL))
	nWith, err := New(&cfgWith.Networks[0], cfgWith)
	if err != nil {
		t.Fatal(err)
	}

	// With genesisTime, named slot paths must get a TTL in (0, policyTTL].
	ttl := nWith.effectiveCacheTTL(4*time.Second, "/eth/v1/beacon/headers")
	if ttl <= 0 || ttl > 4*time.Second {
		t.Errorf("named path with genesisTime: expected 0 < ttl <= 4s, got %v", ttl)
	}
	ttl2 := nWith.effectiveCacheTTL(4*time.Second, "/eth/v1/beacon/headers/head")
	if ttl2 <= 0 || ttl2 > 4*time.Second {
		t.Errorf("named path /head with genesisTime: expected 0 < ttl <= 4s, got %v", ttl2)
	}

	// Numeric slot paths must pass through unchanged (no slot alignment).
	if got := nWith.effectiveCacheTTL(12*time.Second, "/eth/v1/beacon/headers/12345"); got != 12*time.Second {
		t.Errorf("numeric slot with genesisTime: expected 12s passthrough, got %v", got)
	}

	// Build a network without genesisTime — TTL must pass through unchanged.
	id2 := netID(t)
	cfgWithout := mustCfgText(t, fmt.Sprintf(`
logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: u1
        url: %q
    cache: { enabled: false }
`, id2, up.URL))
	nWithout, err := New(&cfgWithout.Networks[0], cfgWithout)
	if err != nil {
		t.Fatal(err)
	}
	if got := nWithout.effectiveCacheTTL(4*time.Second, "/eth/v1/beacon/headers"); got != 4*time.Second {
		t.Errorf("named path without genesisTime: expected 4s passthrough, got %v", got)
	}
}

func TestCacheKeyPath(t *testing.T) {
	t.Parallel()
	tests := []struct {
		key  string
		want string
	}{
		{"mainnet:GET:/eth/v1/beacon/headers", "/eth/v1/beacon/headers"},
		{"mainnet:GET:/eth/v1/beacon/headers/head", "/eth/v1/beacon/headers/head"},
		{"mainnet:GET:/eth/v1/beacon/headers/12345", "/eth/v1/beacon/headers/12345"},
		{"mainnet:GET:/eth/v1/beacon/headers/head:upstream=client:lighthouse", "/eth/v1/beacon/headers/head"},
		{"mainnet:GET:/eth/v1/beacon/headers:accept=binary", "/eth/v1/beacon/headers"},
		{"mainnet:GET:/eth/v1/beacon/headers:accept=binary:upstream=u1", "/eth/v1/beacon/headers"},
		{"mainnet:GET:/eth/v1/node/syncing?slot=1", "/eth/v1/node/syncing"},
		{"mainnet:HEAD:/eth/v1/beacon/headers/head", "/eth/v1/beacon/headers/head"},
	}
	for _, tt := range tests {
		if got := cacheKeyPath(tt.key); got != tt.want {
			t.Errorf("cacheKeyPath(%q) = %q, want %q", tt.key, got, tt.want)
		}
	}
}

func TestIsNamedHeadCacheKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		key  string
		want bool
	}{
		{"mainnet:GET:/eth/v1/beacon/headers", true},
		{"mainnet:GET:/eth/v1/beacon/headers/head", true},
		{"mainnet:GET:/eth/v1/beacon/headers/finalized", true},
		{"mainnet:GET:/eth/v1/beacon/headers/justified", true},
		{"mainnet:GET:/eth/v1/beacon/blocks/head:upstream=u1", true},
		{"mainnet:GET:/eth/v1/beacon/states/head/validators", true},
		{"mainnet:GET:/eth/v1/beacon/headers/12345", false},
		{"mainnet:GET:/eth/v1/beacon/blocks/99999", false},
		{"mainnet:GET:/eth/v1/node/syncing", false},
	}
	for _, tt := range tests {
		if got := isNamedHeadCacheKey(tt.key); got != tt.want {
			t.Errorf("isNamedHeadCacheKey(%q) = %v, want %v", tt.key, got, tt.want)
		}
	}
}

func TestHeadWatcher_InvalidatesOnHeadEvent(t *testing.T) {
	t.Parallel()

	// Track whether PurgeIf was called.
	purged := make(chan int, 4)

	// Fake upstream SSE server that sends one head event then keeps the
	// connection open until the client disconnects.
	sseServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/eth/v1/events" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		fmt.Fprint(w, "event: head\ndata: {\"slot\":\"100\"}\n\n") //nolint:errcheck
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		// Hold connection open until client disconnects.
		<-r.Context().Done()
	}))
	defer sseServer.Close()

	id := netID(t)
	cfg := mustCfgText(t, fmt.Sprintf(`
logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe: { timeout: { duration: 10s } }
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
      - id: u1
        url: %q
    cache: { enabled: true, maxSize: 32 }
`, id, sseServer.URL))

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Seed the cache with a named-head entry.
	n.cache.Set(id+":GET:/eth/v1/beacon/headers/head", 200,
		http.Header{"Content-Type": []string{"application/json"}},
		[]byte(`{}`), 4*time.Second)
	// And a numeric entry that must NOT be purged.
	n.cache.Set(id+":GET:/eth/v1/beacon/headers/12345", 200,
		http.Header{"Content-Type": []string{"application/json"}},
		[]byte(`{}`), 12*time.Second)

	if n.cache.Size() != 2 {
		t.Fatalf("expected 2 pre-seeded cache entries, got %d", n.cache.Size())
	}

	// Wrap PurgeIf to capture calls.
	origPurge := n.cache

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start the watcher.
	w := startHeadWatcher(ctx, id, n.pool, origPurge, nil)

	// Wait for the head event to be processed (max 3 s).
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if n.cache.Get(id+":GET:/eth/v1/beacon/headers/head") == nil {
			purged <- 1
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancel()
	w.wait()

	select {
	case <-purged:
		// head entry was invalidated — pass
	default:
		t.Error("head cache entry was not invalidated after head event")
	}

	// Numeric entry must still be present.
	if n.cache.Get(id+":GET:/eth/v1/beacon/headers/12345") == nil {
		t.Error("numeric slot cache entry was unexpectedly invalidated")
	}
}

func TestNetwork_POSTBodyForwardedWithoutRetryConfig(t *testing.T) {
	var gotBody []byte
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	if cfg.Failsafe.Retry != nil || cfg.Failsafe.Hedge != nil {
		t.Fatal("test requires a config without retry/hedge")
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	body := `["1","2","3"]`
	req := httptest.NewRequest(http.MethodPost, "/eth/v1/beacon/states/head/validators", strings.NewReader(body))
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d %q", rec.Code, rec.Body.String())
	}
	if string(gotBody) != body {
		t.Fatalf("upstream body: got %q want %q", gotBody, body)
	}
}

func TestNetwork_POSTBodyTooLargeReturns413(t *testing.T) {
	upstreamCalled := false
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalled = true
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/eth/v1/beacon/states/head/validators",
		io.LimitReader(neverEnding('x'), 32<<20+1))
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status: got %d want 413", rec.Code)
	}
	if upstreamCalled {
		t.Fatal("oversized body must not reach the upstream")
	}
}

type neverEnding byte

func (b neverEnding) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(b)
	}
	return len(p), nil
}

func TestReadBodyCapped_EnforcesLimit(t *testing.T) {
	t.Parallel()
	body, err := readBodyCapped(strings.NewReader("12345"), 5)
	if err != nil || string(body) != "12345" {
		t.Fatalf("exact-limit read failed: %v %q", err, body)
	}
	if _, err := readBodyCapped(strings.NewReader("123456"), 5); err == nil {
		t.Fatal("expected error for body exceeding limit")
	}
	body, err = readBodyCapped(strings.NewReader("123456"), 0)
	if err != nil || string(body) != "123456" {
		t.Fatalf("limit 0 must mean unlimited: %v %q", err, body)
	}
}

func TestNetwork_OversizedUpstreamResponseReturns502(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(bytes.Repeat([]byte("x"), 1024)) //nolint:errcheck
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Server.MaxResponseBodyBytes = 512
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: got %d want 502", rec.Code)
	}
}

func TestNetwork_HEADPreservesUpstreamContentLength(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "12345")
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodHead, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Length"); got != "12345" {
		t.Fatalf("Content-Length: got %q want 12345", got)
	}
}

func TestNetwork_SpecAcceptHeaderKeepsRepresentationsSeparate(t *testing.T) {
	sszBody := []byte{0x0a, 0x0b, 0x0c, 0x0d}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Emulate a CL node honoring q-values: any Accept mentioning
		// octet-stream first is served SSZ.
		if strings.Contains(r.Header.Get("Accept"), "application/octet-stream") {
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(sszBody)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"json"}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true
	cfg.Networks[0].Cache.Policies = []config.CachePolicy{{
		Pattern: `^/eth/v1/beacon/blobs/\d+$`,
		TTL:     time.Minute,
	}}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	// The beacon-API spec's recommended SSZ Accept header (q-valued).
	sszReq := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/456", nil)
	sszReq.Header.Set("Accept", "application/octet-stream;q=1.0,application/json;q=0.9")
	sszRec := httptest.NewRecorder()
	n.ServeHTTP(sszRec, sszReq)
	if sszRec.Code != http.StatusOK || !bytes.Equal(sszRec.Body.Bytes(), sszBody) {
		t.Fatalf("ssz response: %d %q", sszRec.Code, sszRec.Body.Bytes())
	}

	jsonReq := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/456", nil)
	jsonRec := httptest.NewRecorder()
	n.ServeHTTP(jsonRec, jsonReq)
	if got := jsonRec.Body.String(); got != `{"data":"json"}` {
		t.Fatalf("json client received wrong representation: %q", got)
	}

	// A second q-valued SSZ request must hit the binary-keyed cache entry.
	sszReq2 := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/456", nil)
	sszReq2.Header.Set("Accept", "application/octet-stream;q=1.0,application/json;q=0.9")
	sszRec2 := httptest.NewRecorder()
	n.ServeHTTP(sszRec2, sszReq2)
	if got := sszRec2.Header().Get("X-Ebeacon-Cache"); got != "HIT" {
		t.Fatalf("second ssz request should be a cache hit, got %q", got)
	}
	if !bytes.Equal(sszRec2.Body.Bytes(), sszBody) {
		t.Fatalf("cached ssz body: %q", sszRec2.Body.Bytes())
	}
}

func TestNetwork_MismatchedRepresentationIsNotCached(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Misbehaving upstream: returns SSZ regardless of Accept.
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write([]byte{0x01, 0x02})
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true
	cfg.Networks[0].Cache.Policies = []config.CachePolicy{{
		Pattern: `^/eth/v1/beacon/blobs/\d+$`,
		TTL:     time.Minute,
	}}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	jsonReq := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/456", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, jsonReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}

	jsonReq2 := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blobs/456", nil)
	rec2 := httptest.NewRecorder()
	n.ServeHTTP(rec2, jsonReq2)
	if got := rec2.Header().Get("X-Ebeacon-Cache"); got == "HIT" {
		t.Fatal("SSZ body must not be cached under a JSON-keyed entry")
	}
}

func TestNetwork_HedgeLoserConnectionsReturnToZero(t *testing.T) {
	bothArrived := make(chan struct{})
	var arrived atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if arrived.Add(1) == 2 {
			close(bothArrived)
		}
		select {
		case <-bothArrived:
		case <-time.After(2 * time.Second):
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"ok"}`))
	})
	upA := httptest.NewServer(handler)
	defer upA.Close()
	upB := httptest.NewServer(handler)
	defer upB.Close()

	id := netID(t)
	cfg := mustCfg(t, id, upA.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "u1", URL: upA.URL},
		{ID: "u2", URL: upB.URL},
	}
	cfg.Failsafe.Hedge = &config.HedgeConfig{Delay: time.Millisecond, MaxCount: 1}

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d", rec.Code)
	}

	u1, u2 := n.pool.ByID("u1"), n.pool.ByID("u2")
	deadline := time.Now().Add(2 * time.Second)
	for {
		if u1.ActiveConns() == 0 && u2.ActiveConns() == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("hedge loser leaked active connections: u1=%d u2=%d",
				u1.ActiveConns(), u2.ActiveConns())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func hedgeFastFailNetwork(t *testing.T, failingURL, okURL string) *Network {
	t.Helper()
	cfg := mustCfg(t, netID(t), failingURL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "u1", URL: failingURL, Priority: 0},
		{ID: "u2", URL: okURL, Priority: 1},
	}
	cfg.Failsafe.Hedge = &config.HedgeConfig{Delay: 2 * time.Second, MaxCount: 1}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func serveHedgeFastFail(t *testing.T, n *Network) {
	t.Helper()
	start := time.Now()
	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d body %q", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("next hedge waited for the hedge delay: took %v", elapsed)
	}
}

func TestNetwork_HedgeFiresNextOnFast5xx(t *testing.T) {
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failing.Close()
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":"ok"}`))
	}))
	defer ok.Close()

	serveHedgeFastFail(t, hedgeFastFailNetwork(t, failing.URL, ok.URL))
}

func TestNetwork_HedgeFiresNextOnConnectionError(t *testing.T) {
	closed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":"ok"}`))
	}))
	defer ok.Close()

	serveHedgeFastFail(t, hedgeFastFailNetwork(t, closedURL, ok.URL))
}

func TestNetwork_HedgeStalled5xxBodyDoesNotBlock(t *testing.T) {
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer failing.Close()
	ok := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"data":"ok"}`))
	}))
	defer ok.Close()

	n := hedgeFastFailNetwork(t, failing.URL, ok.URL)
	serveHedgeFastFail(t, n)

	u1, u2 := n.pool.ByID("u1"), n.pool.ByID("u2")
	deadline := time.Now().Add(2 * time.Second)
	for u1.ActiveConns() != 0 || u2.ActiveConns() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("stalled 5xx attempt leaked active connections: u1=%d u2=%d", u1.ActiveConns(), u2.ActiveConns())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestNetwork_DrainedHedgeAttemptFreesRecoveryProbe(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	// Both attempts hang until the failsafe deadline fires, so they are
	// drained with context.DeadlineExceeded rather than a client cancel —
	// the outcome that used to strand the half-open recovery probe.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	upA := httptest.NewServer(handler)
	defer upA.Close()
	upB := httptest.NewServer(handler)
	defer upB.Close()

	id := netID(t)
	cfg := mustCfg(t, id, upA.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "u1", URL: upA.URL},
		{ID: "u2", URL: upB.URL},
	}
	cfg.Failsafe.Hedge = &config.HedgeConfig{Delay: time.Millisecond, MaxCount: 1}
	cfg.Failsafe.Timeout = &config.TimeoutConfig{Duration: 50 * time.Millisecond}
	cfg.Failsafe.CircuitBreaker = &config.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		HalfOpenAfter:    10 * time.Millisecond,
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	u2 := n.pool.ByID("u2")
	u2.CBFailure()
	time.Sleep(20 * time.Millisecond)
	if !u2.IsReady() {
		t.Fatal("circuit should offer a recovery probe after the open interval")
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	deadline := time.Now().Add(2 * time.Second)
	for {
		if u2.IsReady() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("drained hedge attempt stranded the half-open recovery probe, leaving the upstream permanently unroutable")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestNetwork_OpenCircuitStillServesLastResortUpstream(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"ok"}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Failsafe.CircuitBreaker = &config.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		HalfOpenAfter:    time.Hour,
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("first request status: got %d want 502", rec.Code)
	}
	u := n.pool.ByID("u1")
	if u.IsReady() {
		t.Fatal("a 500 should have opened the circuit")
	}

	// The pool's last-resort tier still hands out this upstream; dispatching
	// through an open circuit is what keeps a single-upstream network serving
	// instead of hard-failing for the whole recovery window.
	req = httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec = httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("open-circuit last-resort request: got %d want 200", rec.Code)
	}
	if u.IsReady() {
		t.Fatal("an advisory success must not close the circuit early")
	}
}

func TestNetwork_HalfOpenProbeBodyReadFailureCountsAsFailure(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "64")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte(`{"data":`)); err != nil {
			return
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		conn.Close() //nolint:errcheck
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Failsafe.CircuitBreaker = &config.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		HalfOpenAfter:    10 * time.Millisecond,
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	u := n.pool.ByID("u1")
	u.CBFailure()
	time.Sleep(20 * time.Millisecond)
	if !u.IsReady() {
		t.Fatal("circuit should offer a recovery probe after the open interval")
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("truncated body status: got %d want 502", rec.Code)
	}

	// Headers arrived, but the body did not: the probe must not be credited
	// with a success that would close the circuit on an unusable response.
	if u.IsReady() {
		t.Fatal("a probe whose body failed mid-read must count as a failure")
	}
}

func TestNetwork_MultiplexedSelectedServerErrorTripsCircuitBreaker(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"code":500}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Failsafe.CircuitBreaker = &config.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		HalfOpenAfter:    time.Hour,
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	// A pinned upstream returns its 5xx to the caller, and GET responses are
	// settled on the multiplexed path — which must apply the same
	// status-to-outcome rule as the direct path.
	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.Header.Set("X-EBEACON-Use-Upstream", "u1")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status: got %d want 500", rec.Code)
	}

	if u := n.pool.ByID("u1"); u.IsReady() {
		t.Fatal("a pinned 5xx must count as a circuit-breaker failure, not a success")
	}
}

func TestNetwork_ClientCancelDoesNotTripCircuitBreaker(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Failsafe.CircuitBreaker = &config.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		HalfOpenAfter:    time.Hour,
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	cctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/eth/v1/beacon/states/head/validators",
		strings.NewReader(`["1"]`)).WithContext(cctx)
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		n.ServeHTTP(rec, req)
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done

	if u := n.pool.ByID("u1"); !u.IsReady() {
		t.Fatal("client disconnect must not trip the circuit breaker")
	}
}

func TestNetwork_FailsafeTimeoutStillTripsCircuitBreaker(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	cfg.Failsafe.Timeout = &config.TimeoutConfig{Duration: 50 * time.Millisecond}
	cfg.Failsafe.CircuitBreaker = &config.CircuitBreakerConfig{
		FailureThreshold: 1,
		SuccessThreshold: 1,
		HalfOpenAfter:    time.Hour,
	}
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/eth/v1/beacon/states/head/validators",
		strings.NewReader(`["1"]`))
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: got %d want 502", rec.Code)
	}
	if u := n.pool.ByID("u1"); u.IsReady() {
		t.Fatal("failsafe timeout must still count as a circuit breaker failure")
	}
}

func TestNetwork_MultiplexLeaderDisconnectDoesNotFailFollowers(t *testing.T) {
	arrived := make(chan struct{})
	release := make(chan struct{})
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		close(arrived)
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"ok"}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil).WithContext(leaderCtx)
		n.ServeHTTP(httptest.NewRecorder(), req)
	}()
	<-arrived

	followerRec := httptest.NewRecorder()
	followerDone := make(chan struct{})
	go func() {
		defer close(followerDone)
		req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
		n.ServeHTTP(followerRec, req)
	}()
	time.Sleep(50 * time.Millisecond)

	cancelLeader()
	select {
	case <-leaderDone:
	case <-time.After(2 * time.Second):
		t.Fatal("leader handler did not return after client disconnect")
	}

	close(release)
	select {
	case <-followerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("follower did not complete")
	}
	if followerRec.Code != http.StatusOK {
		t.Fatalf("follower status: got %d want 200 (leader disconnect must not fail followers)", followerRec.Code)
	}
	if hits.Load() != 1 {
		t.Fatalf("upstream hits: got %d want 1 (execution must stay shared)", hits.Load())
	}
}

func TestNetwork_MultiplexFollowerCancelReturnsPromptly(t *testing.T) {
	arrived := make(chan struct{})
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(arrived)
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":"ok"}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	leaderRec := httptest.NewRecorder()
	leaderDone := make(chan struct{})
	go func() {
		defer close(leaderDone)
		req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
		n.ServeHTTP(leaderRec, req)
	}()
	<-arrived

	followerCtx, cancelFollower := context.WithCancel(context.Background())
	followerDone := make(chan struct{})
	go func() {
		defer close(followerDone)
		req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil).WithContext(followerCtx)
		n.ServeHTTP(httptest.NewRecorder(), req)
	}()
	time.Sleep(50 * time.Millisecond)

	cancelFollower()
	select {
	case <-followerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("follower must return promptly when its own client cancels")
	}

	close(release)
	select {
	case <-leaderDone:
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not complete")
	}
	if leaderRec.Code != http.StatusOK {
		t.Fatalf("leader status: got %d want 200", leaderRec.Code)
	}
}

func TestForward_AppendsRealPeerToXFF(t *testing.T) {
	var gotXFF string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotXFF = r.Header.Get("X-Forwarded-For")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.RemoteAddr = "192.0.2.10:5555"
	req.Header.Set("X-Forwarded-For", "1.2.3.4")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if gotXFF != "1.2.3.4, 192.0.2.10" {
		t.Fatalf("upstream XFF chain must end with the real peer, got %q", gotXFF)
	}
}

func TestForward_ConnectionNominatedXFFIsNotSmuggled(t *testing.T) {
	var gotXFF string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotXFF = r.Header.Get("X-Forwarded-For")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	req.RemoteAddr = "192.0.2.10:5555"
	req.Header.Set("Connection", "X-Forwarded-For")
	req.Header.Set("X-Forwarded-For", "1.2.3.4")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if gotXFF != "192.0.2.10" {
		t.Fatalf("a Connection-nominated XFF must be stripped, leaving only the peer, got %q", gotXFF)
	}
}

func TestRequiredSelectorFromValue_GlobPrefixRoundTrip(t *testing.T) {
	t.Parallel()
	sel := upstream.Selector{Glob: "*lighthouse*"}
	parsed := upstream.ParseSelector(sel.String())
	if parsed.Glob != "*lighthouse*" || parsed.ID != "" || parsed.ClientType != "" {
		t.Fatalf("glob scope label must round-trip, got %+v", parsed)
	}
}

func TestForward_PreservesPercentEncodedPath(t *testing.T) {
	var gotURI string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotURI = r.RequestURI
		_, _ = w.Write([]byte(`{}`))
	}))
	defer up.Close()

	id := netID(t)
	cfg := mustCfg(t, id, up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}

	target := "/eth/v1/x/head%3Ffoo"
	req := httptest.NewRequest(http.MethodGet, target, nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if gotURI != target {
		t.Fatalf("upstream URI: got %q want %q (encoded segment content must survive)", gotURI, target)
	}
}

func TestNetwork_MultiplexedPanicDoesNotCrashProcess(t *testing.T) {
	id := netID(t)
	cfg := mustCfg(t, id, "http://127.0.0.1:1", nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	u := n.pool.ByID("u1")
	if u == nil {
		t.Fatal("expected upstream u1")
	}
	// A transport that panics stands in for any nil-deref/bug on the request
	// path. If the panic escaped singleflight it would crash the test binary.
	u.Client = &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		panic("boom")
	})}

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status: got %d, want 502 (panic must surface as an error, not a crash)", rec.Code)
	}
}

func TestNetwork_SelectedCandidatesCancelDuringBackoffNoLeak(t *testing.T) {
	// First candidate returns a pruning-shaped 404 (buffered as lastResp);
	// the failsafe timeout then fires during the retry backoff before the
	// second candidate. The buffered response's tracked body must be closed
	// or its DecrActive leaks the upstream's activeConns.
	pruneHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})
	upA := httptest.NewServer(pruneHandler)
	defer upA.Close()
	upB := httptest.NewServer(pruneHandler)
	defer upB.Close()

	id := netID(t)
	cfg := mustCfg(t, id, upA.URL, nil)
	cfg.Networks[0].Upstreams = []config.UpstreamConfig{
		{ID: "prune-a", URL: upA.URL},
		{ID: "prune-b", URL: upB.URL},
	}
	cfg.Failsafe.Timeout = &config.TimeoutConfig{Duration: 80 * time.Millisecond}
	cfg.Failsafe.Retry = &config.RetryConfig{MaxAttempts: 2, Delay: 400 * time.Millisecond, Backoff: 1}
	cfg.Failsafe.Hedge = nil

	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	seedHeadSlot(t, n, 20_000_000)

	req := httptest.NewRequest(http.MethodGet, "/eth/v1/beacon/blob_sidecars/100", nil)
	req.Header.Set("X-EBEACON-Use-Upstream", "prune-*")
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)

	deadline := time.Now().Add(2 * time.Second)
	for {
		a, b := n.pool.ByID("prune-a").ActiveConns(), n.pool.ByID("prune-b").ActiveConns()
		if a == 0 && b == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("activeConns leaked after cancel-during-backoff: prune-a=%d prune-b=%d", a, b)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func unzstdString(t *testing.T, payload []byte) string {
	t.Helper()
	zr, err := zstd.NewReader(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("read zstd response: %v", err)
	}
	defer zr.Close()
	body, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("decode zstd response: %v", err)
	}
	return string(body)
}

func TestNetwork_ZstdResponses(t *testing.T) {
	payload := `{"data":"` + strings.Repeat("validator", 400) + `"}`
	for _, tc := range []struct {
		name          string
		compressMin   int64
		maxBytes      int64
		disableZstd   bool
		accept        string
		wantEncoding  string
		wantHitLength bool
	}{
		{name: "gzip preferred", accept: "gzip;q=1, zstd;q=0.1", wantEncoding: "gzip", compressMin: 1024},
		{name: "uppercase rejection", accept: "gzip, zstd;Q=0", wantEncoding: "gzip"},
		{name: "zstd preferred over gzip", accept: "gzip, deflate, br, zstd", wantEncoding: "zstd"},
		{name: "zstd with byte limits", maxBytes: 1 << 20, accept: "zstd", wantEncoding: "zstd"},
		{name: "zstd disabled", disableZstd: true, accept: "gzip, zstd", wantEncoding: "gzip"},
		{name: "packed entry to zstd client", compressMin: 1024, accept: "zstd", wantEncoding: "zstd", wantHitLength: true},
		{name: "packed entry to gzip client", compressMin: 1024, accept: "gzip", wantEncoding: "gzip"},
		{name: "packed entry to plain client", compressMin: 1024},
		{name: "packed entry with zstd disabled", compressMin: 1024, disableZstd: true, accept: "zstd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(payload))
			}))
			defer up.Close()

			cfg := mustCfg(t, netID(t), up.URL, nil)
			cfg.Networks[0].Cache.Enabled = true
			cfg.Networks[0].Cache.CompressMinBytes = tc.compressMin
			cfg.Networks[0].Cache.MaxBytes = tc.maxBytes
			if tc.disableZstd {
				cfg.Server.EnableZstd = new(bool)
			}
			n, err := New(&cfg.Networks[0], cfg)
			if err != nil {
				t.Fatal(err)
			}

			// The first request is a miss, the next two are hits.
			for i := range 3 {
				req := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
				if tc.accept != "" {
					req.Header.Set("Accept-Encoding", tc.accept)
				}
				rec := httptest.NewRecorder()
				n.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("request %d status: got %d", i, rec.Code)
				}
				if got := rec.Header().Get("Content-Encoding"); got != tc.wantEncoding {
					t.Fatalf("request %d encoding: got %q want %q", i, got, tc.wantEncoding)
				}
				if got := rec.Header().Get("Vary"); got != "Accept-Encoding" {
					t.Fatalf("request %d Vary: got %q", i, got)
				}
				var got string
				switch tc.wantEncoding {
				case "zstd":
					got = unzstdString(t, rec.Body.Bytes())
				case "gzip":
					got = gunzipString(t, rec.Body.Bytes())
				default:
					got = rec.Body.String()
					if cl := rec.Header().Get("Content-Length"); cl != strconv.Itoa(len(payload)) {
						t.Fatalf("request %d plain Content-Length: got %q", i, cl)
					}
				}
				if got != payload {
					t.Fatalf("request %d body mismatch: got %d bytes want %d", i, len(got), len(payload))
				}
				if tc.wantHitLength {
					if cl := rec.Header().Get("Content-Length"); cl != strconv.Itoa(rec.Body.Len()) {
						t.Fatalf("request %d Content-Length: got %q want %d", i, cl, rec.Body.Len())
					}
				}
			}
			if hits.Load() != 1 {
				t.Fatalf("expected one upstream hit, got %d", hits.Load())
			}
		})
	}
}

func TestNetwork_PackedCacheSkipsOctetStream(t *testing.T) {
	want := bytes.Repeat([]byte{0xab, 0xcd, 0xef, 0x42}, 600)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(want)
	}))
	defer up.Close()

	cfg := mustCfg(t, netID(t), up.URL, nil)
	cfg.Networks[0].Cache.Enabled = true
	cfg.Networks[0].Cache.CompressMinBytes = 1024
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		req := httptest.NewRequest(http.MethodGet, "/eth/v2/beacon/blocks/head", nil)
		req.Header.Set("Accept", "application/octet-stream")
		req.Header.Set("Accept-Encoding", "zstd")
		rec := httptest.NewRecorder()
		n.ServeHTTP(rec, req)
		if got := rec.Header().Get("Content-Encoding"); got != "" {
			t.Fatalf("request %d: SSZ must stay unencoded, got %q", i, got)
		}
		if !bytes.Equal(rec.Body.Bytes(), want) {
			t.Fatalf("request %d: body mismatch", i)
		}
	}
	for _, e := range n.cache.Entries(0, false) {
		if e.BodySize != len(want) {
			t.Fatalf("entry size: got %d want %d", e.BodySize, len(want))
		}
	}
}

func TestWriteZstdStreamsLargeBodies(t *testing.T) {
	for _, size := range []int{2000, 3 << 20} {
		body := bytes.Repeat([]byte("validator"), size/9)
		var buf bytes.Buffer
		writeZstd(&buf, body)
		if got := unzstdString(t, buf.Bytes()); got != string(body) {
			t.Fatalf("size %d: round trip mismatch", size)
		}
	}
}

func TestAcceptsEncoding(t *testing.T) {
	for accept, want := range map[string]bool{
		"zstd":                   true,
		"gzip, deflate, zstd":    true,
		"gzip;q=1.0, ZSTD;q=0.5": true,
		"gzip, zstd;q=0":         false,
		"gzip, zstd; q=0.0":      false,
		"gzip, *":                false,
		"zstdx":                  false,
		"":                       false,
	} {
		if got := encodingQuality(accept, "zstd") > 0; got != want {
			t.Errorf("acceptsEncoding(%q): got %v want %v", accept, got, want)
		}
	}
}

func TestPurgeDuringFill(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Accept-Encoding") != "identity" {
			t.Error("client coding forwarded upstream")
		}
		if calls.Add(1) == 1 {
			close(started)
			<-release
			_, _ = w.Write([]byte("old"))
			return
		}
		_, _ = w.Write([]byte(strings.Repeat("fresh", 500)))
	}))
	defer up.Close()
	cfg := mustCfg(t, netID(t), up.URL, nil)
	cfg.Server.EnableGzip = new(bool)
	cfg.Networks[0].Cache.Enabled = true
	cfg.Networks[0].Cache.CompressMinBytes = 1
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	fetch := func(encoding string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, "/eth/v1/node/version", nil)
		r.Header.Set("Accept-Encoding", encoding)
		rec := httptest.NewRecorder()
		n.ServeHTTP(rec, r)
		return rec
	}
	done := make(chan struct{})
	go func() { defer close(done); fetch("zstd") }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("no upstream request")
	}
	n.cache.PurgeCollect(func(string) bool { return true })
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() { second <- fetch("zstd") }()
	var rec *httptest.ResponseRecorder
	select {
	case rec = <-second:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("joined purged request")
	}
	close(release)
	<-done
	want := strings.Repeat("fresh", 500)
	if unzstdString(t, rec.Body.Bytes()) != want {
		t.Fatal("wrong fresh response")
	}
	hit := fetch("")
	if hit.Header().Get("X-Ebeacon-Cache") != "HIT" || hit.Body.String() != want || calls.Load() != 2 {
		t.Fatal("old fill overwrote fresh response")
	}
}

func TestValidatorIDQueries(t *testing.T) {
	pubkey := "0x" + strings.Repeat("ab", 48)
	for _, endpoint := range []string{"validators", "validator_balances"} {
		t.Run(endpoint, func(t *testing.T) {
			path := "/eth/v1/beacon/states/head/" + endpoint
			want := "id=1&id=" + pubkey + "&id=1&id=2&status=active%2Cpending"
			var hits atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits.Add(1)
				if r.URL.RawQuery != want {
					t.Errorf("upstream query = %q, want %q", r.URL.RawQuery, want)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"data":[]}`))
			}))
			defer up.Close()
			id := netID(t)
			cfg := mustCfg(t, id, up.URL, nil)
			cfg.Networks[0].Cache.Enabled = true
			n, err := New(&cfg.Networks[0], cfg)
			if err != nil {
				t.Fatal(err)
			}
			var key string
			for i, query := range []string{
				"id=1%2C" + pubkey + "&id=1,2&status=active,pending&secret=ignored",
				"id=1," + pubkey + ",1,2&status=active%2Cpending",
				want,
			} {
				req := httptest.NewRequest(http.MethodGet, path+"?"+query, nil)
				got := dedupKey(id, req.Method, req.URL, nil, "", false)
				if i == 0 {
					key = got
				} else if got != key {
					t.Fatalf("different dedup key: %q", got)
				}
				rec := httptest.NewRecorder()
				n.ServeHTTP(rec, req)
				if rec.Code != 200 || (i > 0 && rec.Header().Get("X-Ebeacon-Cache") != "HIT") {
					t.Fatalf("request %d: %d %v", i, rec.Code, rec.Header())
				}
				if req.URL.RawQuery != query {
					t.Fatal("mutated caller query")
				}
			}
			if hits.Load() != 1 {
				t.Fatal("equivalent queries did not share cache")
			}
		})
	}
}

func TestValidatorIDQueryScope(t *testing.T) {
	const base = "/eth/v1/beacon/states/123/"
	for _, tc := range []struct{ method, path, query, want string }{
		{"GET", "validators/", "id=2%2c1", "id=2&id=1"},
		{"GET", "validators", "id=1&id=2,1&id=3", "id=1&id=2&id=1&id=3"},
		{"GET", "validators", "id=1,,2", "id=1%2C%2C2"},
		{"GET", "validators", "id=1%252C2", "id=1%252C2"},
		{"GET", "validators", "status=active,pending", "status=active%2Cpending"},
		{"GET", "validators", "", ""},
		{"GET", "validators/1", "id=1,2", "id=1%2C2"},
		{"GET", "committees", "id=1,2", "id=1%2C2"},
		{"POST", "validators", "id=1,2", "id=1%2C2"},
	} {
		u := &url.URL{Path: base + tc.path, RawQuery: tc.query}
		if got := forwardableQuery(tc.method, u).Encode(); got != tc.want {
			t.Errorf("%+v: got %q", tc, got)
		}
	}
}
