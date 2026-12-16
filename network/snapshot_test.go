package network

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mysticryuujin/ebeacon/config"
)

const snapshotPath = "/eth/v1/beacon/states/head/validators"

func TestSnapshotClassification(t *testing.T) {
	for _, tc := range []struct {
		path, query string
		want        bool
	}{
		{snapshotPath, "", true}, {snapshotPath, "id=&status=active", true}, {snapshotPath, "status=active", true},
		{snapshotPath, "id=1&id=2", false}, {snapshotPath + "/1", "", false}, {snapshotPath, "id=%zz", true},
		{"/eth/v2/debug/beacon/states/finalized", "id=1", true},
		{"/eth/v1/beacon/states/head/pending_deposits", "", false},
	} {
		if isSnapshot("GET", tc.path, tc.query, nil) != tc.want {
			t.Errorf("%s?%s", tc.path, tc.query)
		}
	}
}

func TestSnapshotSpool(t *testing.T) {
	dir := t.TempDir()
	data := bytes.Repeat([]byte("abcdefg"), 2500000)
	read := func(dir string, maxBytes int64) ([]byte, error) {
		return readSnapshot(&http.Response{Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(data))}, maxBytes, dir)
	}
	size := int64(len(data))
	got, err := read(dir, size)
	if err != nil || !bytes.Equal(data, got) || cap(got) != len(got) {
		t.Fatalf("spool mismatch: %v", err)
	}
	if _, err = read(dir, size-1); err == nil {
		t.Fatal("oversize accepted")
	}
	if _, err = read(dir+"/missing", size); !errors.Is(err, errSpool) {
		t.Fatalf("local failure: %v", err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("leftover files: %v %v", files, err)
	}
}

func TestSnapshotQueue(t *testing.T) {
	rejected := func(reason string) float64 {
		return counterValue(t, "ebeacon_snapshot_rejections_total", map[string]string{"reason": reason})
	}
	before := rejected("timeout")
	full := rejected("queue_full")
	l := NewSnapshotLimiter(config.ServerConfig{MaxConcurrentSnapshots: 1, SnapshotQueueTimeout: 20 * time.Millisecond})
	if !l.acquire(t.Context()) {
		t.Fatal("first slot")
	}
	start := time.Now()
	if l.acquire(t.Context()) || time.Since(start) < l.wait {
		t.Fatal("queue timeout")
	}
	if rejected("timeout") != before+1 {
		t.Fatal("missing timeout metric")
	}
	l.waiting <- struct{}{}
	if l.acquire(t.Context()) || rejected("queue_full") != full+1 {
		t.Fatal("missing queue full metric")
	}
	<-l.waiting
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if l.acquire(ctx) {
		t.Fatal("canceled waiter admitted")
	}
	l.release()
	if !l.acquire(t.Context()) {
		t.Fatal("slot not released")
	}
	l.release()
}

func TestSnapshotAcrossNetworks(t *testing.T) {
	var calls atomic.Int32
	data := bytes.Repeat([]byte("x"), 4096)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	}))
	defer up.Close()
	limiter := NewSnapshotLimiter(config.ServerConfig{MaxConcurrentSnapshots: 1})
	makeNet := func() *Network {
		cfg := mustCfg(t, netID(t), up.URL, nil)
		cfg.Server.SnapshotSpoolDir = t.TempDir()
		cfg.Networks[0].Cache.Enabled = true
		cfg.Networks[0].Cache.MaxBytes = 8192
		n, err := New(&cfg.Networks[0], cfg)
		if err != nil {
			t.Fatal(err)
		}
		n.Snapshots = limiter
		return n
	}
	a, b := makeNet(), makeNet()
	get := func(n *Network, path string, status int) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Accept-Encoding", "gzip")
		rec := httptest.NewRecorder()
		n.ServeHTTP(rec, r)
		if rec.Code != status {
			t.Fatalf("%s: %d", path, rec.Code)
		}
		if status == 200 && gunzipString(t, rec.Body.Bytes()) != string(data) {
			t.Fatal("body mismatch")
		}
		return rec
	}
	get(a, snapshotPath, 200)
	if !limiter.acquire(t.Context()) {
		t.Fatal("slot leaked")
	}
	if get(a, snapshotPath, 200).Header().Get("X-Ebeacon-Cache") != "HIT" {
		t.Fatal("expected hit")
	}
	if get(b, snapshotPath, 503).Header().Get("Retry-After") == "" {
		t.Fatal("missing retry delay")
	}
	get(b, snapshotPath+"?id=1", 200)
	post := func(payload string, status int) {
		rec := httptest.NewRecorder()
		b.ServeHTTP(rec, httptest.NewRequest("POST", snapshotPath, bytes.NewBufferString(payload)))
		if rec.Code != status {
			t.Fatalf("POST %s: %d", payload, rec.Code)
		}
	}
	post(`{"ids":[]}`, 503)
	post(`{"ids":["1"]}`, 200)
	limiter.release()
	if err := a.populateCacheKey(t.Context(), a.id+":GET:"+snapshotPath, nil); err != nil || calls.Load() != 3 {
		t.Fatalf("unexpected refresh: %v calls=%d", err, calls.Load())
	}
	post("{}", 200)
	b.snapshotSpoolDir = t.TempDir() + "/missing"
	post("{}", 500)
	get(b, snapshotPath, 500)
	for _, method := range []string{"GET", "POST"} {
		if got := counterValue(t, "ebeacon_snapshot_spool_failures_total", map[string]string{"network": b.id, "method": method}); got != 1 {
			t.Fatalf("%s spool failures: %v", method, got)
		}
	}
	if got := counterValue(t, "ebeacon_requests_total", map[string]string{"network": b.id, "upstream": "none", "status_class": "error"}); got != 2 {
		t.Fatalf("local errors: %v", got)
	}
}

type snapshotWriter struct {
	*httptest.ResponseRecorder
	check func()
}

func (w snapshotWriter) Write(p []byte) (int, error) {
	w.check()
	return w.ResponseRecorder.Write(p)
}
func TestSnapshotSlotReleasedBeforeWrite(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("snapshot"))
	}))
	defer up.Close()
	cfg := mustCfg(t, netID(t), up.URL, nil)
	n, err := New(&cfg.Networks[0], cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Snapshots = NewSnapshotLimiter(config.ServerConfig{MaxConcurrentSnapshots: 1})
	for _, method := range []string{"GET", "POST"} {
		checked := false
		w := snapshotWriter{httptest.NewRecorder(), func() {
			checked = true
			if !n.Snapshots.acquire(t.Context()) {
				t.Fatalf("%s held slot through client write", method)
			}
			n.Snapshots.release()
		}}
		n.ServeHTTP(w, httptest.NewRequest(method, snapshotPath, nil))
		if !checked || w.Code != 200 {
			t.Fatalf("%s: %d", method, w.Code)
		}
	}
}
