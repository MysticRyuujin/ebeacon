package network

import (
	"compress/gzip"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type peerTestUpstream struct {
	id       string
	url      string
	priority int
	archive  bool
}

type peerTestOptions struct {
	maxAttempts int
	hedge       bool
	peerRetry   bool
	timeout     time.Duration
	retryDelay  time.Duration
}

func buildPeerRetryConfig(t *testing.T, id string, ups []peerTestUpstream, opts peerTestOptions) *Network {
	t.Helper()
	var upstreams strings.Builder
	for _, u := range ups {
		fmt.Fprintf(&upstreams, "      - id: %s\n        url: %q\n        priority: %d\n        archive: %t\n", u.id, u.url, u.priority, u.archive)
	}
	retry := ""
	if opts.maxAttempts > 0 {
		delay := opts.retryDelay
		if delay == 0 {
			delay = time.Millisecond
		}
		retry = fmt.Sprintf("\n  retry: { maxAttempts: %d, delay: %s, backoff: 1, maxDelay: %s }", opts.maxAttempts, delay, delay)
	}
	hedge := ""
	if opts.hedge {
		hedge = "\n  hedge: { delay: 1ms, maxCount: 1 }"
	}
	timeout := opts.timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	cfg := mustCfgText(t, fmt.Sprintf(`logLevel: error
server: { host: "127.0.0.1", port: 5555, maxTimeout: 30s }
failsafe:
  timeout: { duration: %s }%s%s
health: { checkInterval: 1h, finalityInterval: 1h, maxSyncDistance: 10 }
rateLimiting: {}
metrics: { enabled: false }
networks:
  - id: %s
    upstreams:
%s    routing:
      loadBalancing: round-robin
      stickySession: false
      pruningPeerRetry: %t
    cache:
      enabled: false
`, timeout, retry, hedge, id, upstreams.String(), opts.peerRetry))
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	seedHeadSlot(t, n, 20_000_000)
	return n
}

func statusServer(t *testing.T, hits *atomic.Int64, status int, body string) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(s.Close)
	return s
}

func serveByRoot(n *Network) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/eth/v2/beacon/blocks/0xdeadbeef", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	return rec
}

func counterValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
	metrics:
		for _, m := range family.GetMetric() {
			for _, lp := range m.GetLabel() {
				if want, ok := labels[lp.GetName()]; ok && want != lp.GetValue() {
					continue metrics
				}
			}
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

func peerRetryCount(t *testing.T, id, outcome string) float64 {
	return counterValue(t, "ebeacon_pruning_peer_retry_total", map[string]string{"network": id, "outcome": outcome})
}

func noArchiveCount(t *testing.T, id string) float64 {
	return counterValue(t, "ebeacon_pruning_error_no_archive_total", map[string]string{"network": id})
}

func TestPeerRetry_PeerServes(t *testing.T) {
	var aHits, bHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusOK, `{"data":"B"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
	}, peerTestOptions{maxAttempts: 2, peerRetry: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "B") {
		t.Fatalf("peer B should serve: got %d %q", rec.Code, rec.Body.String())
	}
	if aHits.Load() != 1 || bHits.Load() != 1 {
		t.Fatalf("hits: a=%d b=%d, want 1 each", aHits.Load(), bHits.Load())
	}
	if got := peerRetryCount(t, id, peerRetryServed); got != 1 {
		t.Fatalf("served metric: got %v want 1", got)
	}
}

func TestPeerRetry_DisabledReturns404(t *testing.T) {
	var aHits, bHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusOK, `{"data":"B"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
	}, peerTestOptions{maxAttempts: 2})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status: got %d want 404", rec.Code)
	}
	if bHits.Load() != 0 {
		t.Fatalf("peer must not be tried with the flag off, got %d hits", bHits.Load())
	}
	if got := noArchiveCount(t, id); got != 1 {
		t.Fatalf("no-archive metric: got %v want 1", got)
	}
}

func TestPeerRetry_RetryUnsetAddsOneAttempt(t *testing.T) {
	var aHits, bHits, cHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusNotFound, `{"message":"B"}`)
	c := statusServer(t, &cHits, http.StatusNotFound, `{"message":"C"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
		{id: "c", url: c.URL, priority: 2},
	}, peerTestOptions{peerRetry: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "A") {
		t.Fatalf("want A's 404: got %d %q", rec.Code, rec.Body.String())
	}
	if total := aHits.Load() + bHits.Load() + cHits.Load(); total != 2 {
		t.Fatalf("total hits: got %d want 2 (a=%d b=%d c=%d)", total, aHits.Load(), bHits.Load(), cHits.Load())
	}
}

func TestPeerRetry_AllPeersPrunedReturnsOriginal(t *testing.T) {
	var aHits, bHits, cHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusNotFound, `{"message":"B"}`)
	c := statusServer(t, &cHits, http.StatusNotFound, `{"message":"C"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
		{id: "c", url: c.URL, priority: 2},
	}, peerTestOptions{maxAttempts: 3, peerRetry: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "A") {
		t.Fatalf("want A's 404: got %d %q", rec.Code, rec.Body.String())
	}
	if aHits.Load() != 1 || bHits.Load() != 1 || cHits.Load() != 1 {
		t.Fatalf("hits: a=%d b=%d c=%d, want 1 each", aHits.Load(), bHits.Load(), cHits.Load())
	}
	if got := peerRetryCount(t, id, peerRetryExhausted); got != 1 {
		t.Fatalf("exhausted metric: got %v want 1", got)
	}
	if got := noArchiveCount(t, id); got != 1 {
		t.Fatalf("no-archive metric: got %v want 1", got)
	}
}

func TestPeerRetry_Peer5xxKeeps404(t *testing.T) {
	var aHits, bHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusServiceUnavailable, `{"message":"B"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
	}, peerTestOptions{maxAttempts: 2, peerRetry: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "A") {
		t.Fatalf("want A's 404, not 502: got %d %q", rec.Code, rec.Body.String())
	}
}

func TestPeerRetry_PeerTimeoutKeeps404(t *testing.T) {
	var aHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer b.Close()

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
	}, peerTestOptions{maxAttempts: 2, peerRetry: true, timeout: 300 * time.Millisecond})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "A") {
		t.Fatalf("want A's 404 after peer timeout: got %d %q", rec.Code, rec.Body.String())
	}
}

func TestPeerRetry_NamedHeadNotRetried(t *testing.T) {
	var aHits, bHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusOK, `{"data":"B"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
	}, peerTestOptions{maxAttempts: 2, peerRetry: true})

	req := httptest.NewRequest(http.MethodGet, "/eth/v2/beacon/blocks/head", nil)
	rec := httptest.NewRecorder()
	n.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status: got %d want 404", rec.Code)
	}
	if bHits.Load() != 0 {
		t.Fatalf("named head 404 must not reach peers, got %d hits", bHits.Load())
	}
}

func TestPeerRetry_ArchiveServesFirst(t *testing.T) {
	var aHits, bHits, archiveHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusOK, `{"data":"B"}`)
	archive := statusServer(t, &archiveHits, http.StatusOK, `{"data":"archive"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
		{id: "archive", url: archive.URL, priority: 10, archive: true},
	}, peerTestOptions{maxAttempts: 3, peerRetry: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "archive") {
		t.Fatalf("archive should serve: got %d %q", rec.Code, rec.Body.String())
	}
	if bHits.Load() != 0 {
		t.Fatalf("peer must not be tried when archive serves, got %d hits", bHits.Load())
	}
}

func TestPeerRetry_ArchiveFailsPeerServes(t *testing.T) {
	var aHits, bHits, archiveHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusOK, `{"data":"B"}`)
	archive := statusServer(t, &archiveHits, http.StatusServiceUnavailable, `{"message":"archive"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
		{id: "archive", url: archive.URL, priority: 10, archive: true},
	}, peerTestOptions{maxAttempts: 3, peerRetry: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "B") {
		t.Fatalf("peer B should serve after archive 503: got %d %q", rec.Code, rec.Body.String())
	}
	if archiveHits.Load() != 1 {
		t.Fatalf("archive should be tried once, got %d", archiveHits.Load())
	}
}

// Regression: the only archive upstream failed before the pruned one 404'd.
// The archive set then held only tried upstreams, and the client got a 502.
func TestPeerRetry_TriedArchiveKeeps404(t *testing.T) {
	var aHits, archiveHits atomic.Int64
	archive := statusServer(t, &archiveHits, http.StatusServiceUnavailable, `{"message":"archive"}`)
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "archive", url: archive.URL, priority: 0, archive: true},
		{id: "a", url: a.URL, priority: 1},
	}, peerTestOptions{maxAttempts: 3})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "A") {
		t.Fatalf("want A's 404, not 502: got %d %q", rec.Code, rec.Body.String())
	}
	if archiveHits.Load() != 1 {
		t.Fatalf("archive must not be retried, got %d hits", archiveHits.Load())
	}
}

func TestPeerRetry_HedgePeerServes(t *testing.T) {
	var aHits, bHits, cHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusNotFound, `{"message":"B"}`)
	c := statusServer(t, &cHits, http.StatusOK, `{"data":"C"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
		{id: "c", url: c.URL, priority: 2},
	}, peerTestOptions{maxAttempts: 3, hedge: true, peerRetry: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "C") {
		t.Fatalf("peer C should serve after both hedges 404: got %d %q", rec.Code, rec.Body.String())
	}
	if aHits.Load() != 1 || bHits.Load() != 1 || cHits.Load() != 1 {
		t.Fatalf("hits: a=%d b=%d c=%d, want 1 each", aHits.Load(), bHits.Load(), cHits.Load())
	}
	if got := peerRetryCount(t, id, peerRetryServed); got != 1 {
		t.Fatalf("served metric: got %v want 1", got)
	}
}

func TestPeerRetry_HedgeDisabledCountsNoArchive(t *testing.T) {
	var aHits, bHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := statusServer(t, &bHits, http.StatusNotFound, `{"message":"B"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
	}, peerTestOptions{maxAttempts: 2, hedge: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status: got %d want 404", rec.Code)
	}
	if got := noArchiveCount(t, id); got != 1 {
		t.Fatalf("no-archive metric: got %v want 1", got)
	}
}

func stalledBodyServer(t *testing.T, hits *atomic.Int64, status int) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(status)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func TestPeerRetry_StalledPrunedBodyDoesNotBlockArchive(t *testing.T) {
	var aHits, archiveHits atomic.Int64
	a := stalledBodyServer(t, &aHits, http.StatusNotFound)
	archive := statusServer(t, &archiveHits, http.StatusOK, `{"data":"archive"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "archive", url: archive.URL, priority: 10, archive: true},
	}, peerTestOptions{maxAttempts: 2, timeout: 3 * time.Second})

	start := time.Now()
	rec := serveByRoot(n)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "archive") {
		t.Fatalf("archive should serve: got %d %q", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("stalled 404 body delayed archive failover: took %v", elapsed)
	}
}

func TestPeerRetry_HedgeTimeoutKeeps404(t *testing.T) {
	var aHits, bHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bHits.Add(1)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer b.Close()

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "b", url: b.URL, priority: 1},
	}, peerTestOptions{maxAttempts: 2, hedge: true, peerRetry: true, timeout: 300 * time.Millisecond})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "A") {
		t.Fatalf("want A's 404 after hedge timeout: got %d %q", rec.Code, rec.Body.String())
	}
}

func TestPeerRetry_HedgeBudgetCountsHedges(t *testing.T) {
	hits := make([]atomic.Int64, 5)
	ups := make([]peerTestUpstream, len(hits))
	for i := range hits {
		s := statusServer(t, &hits[i], http.StatusNotFound, fmt.Sprintf(`{"message":"%d"}`, i))
		ups[i] = peerTestUpstream{id: fmt.Sprintf("u%d", i), url: s.URL, priority: i}
	}

	id := netID(t)
	n := buildPeerRetryConfig(t, id, ups, peerTestOptions{maxAttempts: 3, hedge: true, peerRetry: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status: got %d want 404", rec.Code)
	}
	var total int64
	for i := range hits {
		total += hits[i].Load()
	}
	if total != 3 {
		t.Fatalf("total hits: got %d want 3 (2 hedges + 1 retry)", total)
	}
}

func TestPeerRetry_ArchiveRetryUsesBackoffAndScores(t *testing.T) {
	var aHits, archiveHits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	archive := statusServer(t, &archiveHits, http.StatusServiceUnavailable, `{"message":"archive"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "archive", url: archive.URL, priority: 10, archive: true},
	}, peerTestOptions{maxAttempts: 2, retryDelay: 300 * time.Millisecond})

	start := time.Now()
	rec := serveByRoot(n)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "A") {
		t.Fatalf("want A's 404: got %d %q", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed < 300*time.Millisecond {
		t.Fatalf("archive retry skipped the retry delay: took %v", elapsed)
	}
	if got := counterValue(t, "ebeacon_upstream_errors_total", map[string]string{"network": id, "upstream": "archive"}); got != 1 {
		t.Fatalf("archive 503 should count as an upstream error: got %v", got)
	}
}

func TestPeerRetry_StalledGzipFallbackDiscardedSafely(t *testing.T) {
	var archiveHits atomic.Int64
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusNotFound)
		gz := gzip.NewWriter(w)
		_, _ = gz.Write([]byte(`{"message":`))
		_ = gz.Flush()
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer a.Close()
	archive := statusServer(t, &archiveHits, http.StatusOK, `{"data":"archive"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "archive", url: archive.URL, priority: 10, archive: true},
	}, peerTestOptions{maxAttempts: 2, timeout: 3 * time.Second})

	rec := serveByRoot(n)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "archive") {
		t.Fatalf("archive should serve: got %d %q", rec.Code, rec.Body.String())
	}
	u := n.pool.ByID("a")
	deadline := time.Now().Add(2 * time.Second)
	for u.ActiveConns() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("discarded fallback leaked an active connection: %d", u.ActiveConns())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPeerRetry_HedgeKeepsArchiveAllowance(t *testing.T) {
	var p1Hits, p2Hits, arch1Hits, arch2Hits atomic.Int64
	p1 := statusServer(t, &p1Hits, http.StatusNotFound, `{"message":"p1"}`)
	p2 := statusServer(t, &p2Hits, http.StatusNotFound, `{"message":"p2"}`)
	arch1 := statusServer(t, &arch1Hits, http.StatusServiceUnavailable, `{"message":"arch1"}`)
	arch2 := statusServer(t, &arch2Hits, http.StatusOK, `{"data":"arch2"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "p1", url: p1.URL, priority: 0},
		{id: "p2", url: p2.URL, priority: 1},
		{id: "arch1", url: arch1.URL, priority: 10, archive: true},
		{id: "arch2", url: arch2.URL, priority: 11, archive: true},
	}, peerTestOptions{maxAttempts: 3, hedge: true})

	rec := serveByRoot(n)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "arch2") {
		t.Fatalf("second archive should serve after hedges: got %d %q", rec.Code, rec.Body.String())
	}
}

func TestPeerRetry_StalledArchive5xxBodyDoesNotBlockNextArchive(t *testing.T) {
	var aHits, arch1Hits, arch2Hits atomic.Int64
	a := statusServer(t, &aHits, http.StatusNotFound, `{"message":"A"}`)
	arch1 := stalledBodyServer(t, &arch1Hits, http.StatusServiceUnavailable)
	arch2 := statusServer(t, &arch2Hits, http.StatusOK, `{"data":"arch2"}`)

	id := netID(t)
	n := buildPeerRetryConfig(t, id, []peerTestUpstream{
		{id: "a", url: a.URL, priority: 0},
		{id: "arch1", url: arch1.URL, priority: 10, archive: true},
		{id: "arch2", url: arch2.URL, priority: 11, archive: true},
	}, peerTestOptions{maxAttempts: 3, timeout: 3 * time.Second})

	start := time.Now()
	rec := serveByRoot(n)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "arch2") {
		t.Fatalf("second archive should serve: got %d %q", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("stalled 503 body delayed the next archive: took %v", elapsed)
	}
}
