package cache

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mysticryuujin/ebeacon/config"
)

var cacheLabelSeq atomic.Uint64

func netLabel(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("test_%d_%s", cacheLabelSeq.Add(1), strings.ReplaceAll(t.Name(), "/", "_"))
}

func TestCache_Policy_DefaultGenesis(t *testing.T) {
	t.Parallel()
	c, err := New(netLabel(t), config.CacheConfig{Enabled: true, MaxSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	p := c.Policy(http.MethodGet, "/eth/v1/beacon/genesis")
	if p == nil {
		t.Fatal("expected policy for genesis")
	}
	if p.TTL() != 0 {
		t.Fatalf("genesis TTL: got %v", p.TTL())
	}
}

func TestCache_Policy_DefaultHotPaths(t *testing.T) {
	t.Parallel()
	c, err := New(netLabel(t), config.CacheConfig{Enabled: true, MaxSize: 10})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		path string
		ttl  time.Duration
	}{
		{path: "/eth/v1/node/identity", ttl: time.Hour},
		// Named state IDs get 4 s (slot-boundary aligned when genesisTime is set).
		{path: "/eth/v1/beacon/states/head/validators", ttl: 4 * time.Second},
		{path: "/eth/v1/beacon/states/head/validators/12345", ttl: 4 * time.Second},
		{path: "/eth/v1/beacon/states/head/pending_deposits", ttl: 4 * time.Second},
		// Numeric slot IDs keep the 12 s TTL and are finality-promoted.
		{path: "/eth/v1/beacon/blobs/12345", ttl: 12 * time.Second},
		{path: "/eth/v1/beacon/blob_sidecars/12345", ttl: 12 * time.Second},
		{path: "/eth/v1/beacon/execution_payload_envelopes/head", ttl: 4 * time.Second},
		{path: "/eth/v1/beacon/execution_payload_envelopes/12345", ttl: 12 * time.Second},
		{path: "/eth/v1/beacon/execution_payload_envelopes/0xabc", ttl: 12 * time.Second},
		{path: "/eth/v1/beacon/rewards/blocks/12345", ttl: 12 * time.Second},
		{path: "/eth/v1/beacon/rewards/sync_committee/12345", ttl: 12 * time.Second},
		{path: "/eth/v1/beacon/rewards/attestations/123", ttl: 30 * time.Second},
		{path: "/eth/v1/validator/duties/proposer/123", ttl: 30 * time.Second},
	}

	for _, tt := range tests {
		p := c.Policy(http.MethodGet, tt.path)
		if p == nil {
			t.Fatalf("expected policy for %s", tt.path)
		}
		if got := p.TTL(); got != tt.ttl {
			t.Fatalf("TTL for %s: got %v want %v", tt.path, got, tt.ttl)
		}
	}
}

func TestCache_Policy_DefaultIntentionalMisses(t *testing.T) {
	t.Parallel()
	c, err := New(netLabel(t), config.CacheConfig{Enabled: true, MaxSize: 10})
	if err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{
		"/eth/v1/config/spec",
		"/eth/v1/node/health",
		"/eth/v1/validator/execution_payload_envelopes/100/0xabc",
		"/eth/v1/validator/payload_attestation_data",
		"/eth/v1/beacon/pool/payload_attestations",
		"/eth/v1/validator/duties/ptc/3",
	} {
		if p := c.Policy(http.MethodGet, path); p != nil {
			t.Fatalf("expected no default policy for %s", path)
		}
	}
}

func TestCache_GetSet(t *testing.T) {
	t.Parallel()
	c, err := New(netLabel(t), config.CacheConfig{Enabled: true, MaxSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	c.Set("k1", 200, h, []byte(`{}`), time.Minute)
	e := c.Get("k1")
	if e == nil {
		t.Fatal("expected entry")
	}
	if e.Status() != 200 {
		t.Fatalf("status: %d", e.Status())
	}
}

func TestCache_EntryExpiresAfterTTL(t *testing.T) {
	t.Parallel()
	c, err := New(netLabel(t), config.CacheConfig{Enabled: true, MaxSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	c.Set("ttl-key", 200, h, []byte(`{}`), 20*time.Millisecond)

	time.Sleep(35 * time.Millisecond)

	if got := c.Get("ttl-key"); got != nil {
		t.Fatal("expected expired entry to be evicted")
	}
}

func TestCache_PromotePreventsExpiry(t *testing.T) {
	t.Parallel()
	c, err := New(netLabel(t), config.CacheConfig{Enabled: true, MaxSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	c.Set("promote-key", 200, h, []byte(`{}`), 20*time.Millisecond)
	if got := c.PromoteIf(func(k string) bool { return k == "promote-key" }); got != 1 {
		t.Fatalf("PromoteIf promoted %d entries, want 1", got)
	}

	time.Sleep(35 * time.Millisecond)

	if got := c.Get("promote-key"); got == nil {
		t.Fatal("expected promoted entry to survive original TTL")
	}
}

func TestMemoryStore_EvictsLeastRecentlyUsed(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore(2)
	now := time.Now()

	store.Set("k1", &Entry{key: "k1", status: 200, created: now}, time.Minute)
	store.Set("k2", &Entry{key: "k2", status: 200, created: now}, time.Minute)

	// Touch k1 so k2 becomes LRU.
	if _, ok := store.Get("k1"); !ok {
		t.Fatal("expected k1 in store")
	}

	store.Set("k3", &Entry{key: "k3", status: 200, created: now}, time.Minute)

	if _, ok := store.Get("k2"); ok {
		t.Fatal("expected k2 to be evicted as LRU")
	}
	if _, ok := store.Get("k1"); !ok {
		t.Fatal("expected k1 to remain after LRU eviction")
	}
	if _, ok := store.Get("k3"); !ok {
		t.Fatal("expected k3 to be present")
	}
}

func TestMemoryStore_EntriesReturnsNewestFirstAndSkipsExpired(t *testing.T) {
	t.Parallel()
	store := NewMemoryStore(4)
	now := time.Now()

	store.Set("fresh-1", &Entry{key: "fresh-1", status: 200, created: now}, time.Minute)
	store.Set("expired", &Entry{key: "expired", status: 200, created: now.Add(time.Second), expires: now.Add(-time.Second)}, time.Minute)
	store.Set("fresh-2", &Entry{key: "fresh-2", status: 200, created: now.Add(2 * time.Second)}, time.Minute)

	entries := store.Entries(10, false)
	if len(entries) != 2 {
		t.Fatalf("entries len: got %d want 2", len(entries))
	}
	if entries[0].key != "fresh-2" {
		t.Fatalf("first entry key: got %q want %q", entries[0].key, "fresh-2")
	}
	if entries[1].key != "fresh-1" {
		t.Fatalf("second entry key: got %q want %q", entries[1].key, "fresh-1")
	}
}

func TestCache_EntriesSkipsBodyUnlessRequested(t *testing.T) {
	t.Parallel()
	c, err := New(netLabel(t), config.CacheConfig{Enabled: true, MaxSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"data":"cached"}`)
	c.Set("k1", http.StatusOK, http.Header{"Content-Type": {"application/json"}}, body, time.Minute)

	withoutBody := c.Entries(10, false)
	if len(withoutBody) != 1 {
		t.Fatalf("entries len without body: got %d want 1", len(withoutBody))
	}
	if withoutBody[0].Body != nil {
		t.Fatal("expected body to be omitted by default")
	}
	if withoutBody[0].BodySize != len(body) {
		t.Fatalf("body size without body: got %d want %d", withoutBody[0].BodySize, len(body))
	}

	withBody := c.Entries(10, true)
	if len(withBody) != 1 {
		t.Fatalf("entries len with body: got %d want 1", len(withBody))
	}
	if got := string(withBody[0].Body); got != string(body) {
		t.Fatalf("body with includeBody: got %q want %q", got, body)
	}
}

func TestMemoryStore_PromoteIfSweepsExpired(t *testing.T) {
	t.Parallel()
	m := NewMemoryStore(10)
	m.Set("expired", &Entry{key: "expired", expires: time.Now().Add(-time.Second)}, time.Second)
	m.Set("live", &Entry{key: "live", expires: time.Now().Add(time.Minute)}, time.Minute)

	if got := m.PromoteIf(func(string) bool { return true }); got != 1 {
		t.Fatalf("PromoteIf promoted %d entries, want 1", got)
	}
	if got := m.Len(); got != 1 {
		t.Fatalf("Len after PromoteIf = %d, want 1 (expired entry swept)", got)
	}
}

func TestMemoryByteLimits(t *testing.T) {
	c, err := New(netLabel(t), config.CacheConfig{MaxBytes: 10, MaxEntryBytes: 6})
	if err != nil {
		t.Fatal(err)
	}
	m := c.store.(*MemoryStore)
	put := func(k string, size int) { c.Set(k, 200, nil, make([]byte, 1, size), 0) }
	put("a", 4)
	put("b", 5)
	c.Get("a")
	put("c", 6)
	if c.Get("b") != nil || m.used != 10 || m.Len() != 2 {
		t.Fatal("wrong LRU eviction")
	}
	put("c", 7)
	if c.Get("c") != nil || m.used != 4 {
		t.Fatal("oversize replacement")
	}
	m.maxEntryBytes = 0
	put("big", 11)
	if m.rejected != 2 || m.used != 4 {
		t.Fatalf("rejected=%d bytes=%d", m.rejected, m.used)
	}
	put("a", 2)
	if m.used != 2 {
		t.Fatal("replacement double counted")
	}
	c.Delete("a")
	if m.used != 0 {
		t.Fatal("delete did not release bytes")
	}
	for _, sweep := range []func(){func() { m.Keys() }, func() { m.Entries(10, false) }, func() { m.Get("x") }, func() { m.PromoteIf(func(string) bool { return true }) }} {
		c.Set("x", 200, nil, make([]byte, 5), time.Nanosecond)
		time.Sleep(time.Millisecond)
		sweep()
		if m.used != 0 {
			t.Fatal("expiry did not release bytes")
		}
	}
}

func TestPackedEntries(t *testing.T) {
	body := bytes.Repeat([]byte(`{"validator":"0x00"}`), 200)
	c, err := New(netLabel(t), config.CacheConfig{MaxBytes: 1024, CompressMinBytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{"Content-Type": {"application/json"}}

	e := c.Set("big", 200, h, body, 0)
	if e.Packed() == nil || e.Body() != nil || e.Size() != len(body) {
		t.Fatalf("large body must be packed: packed=%d size=%d", len(e.Packed()), e.Size())
	}
	// The raw body exceeds MaxBytes, so only the packed size can admit it.
	got := c.Get("big")
	if got == nil {
		t.Fatal("packed entry must fit the byte budget")
	}
	if used := c.store.(*MemoryStore).used; used != int64(cap(e.Packed())) {
		t.Fatalf("used: got %d want %d", used, cap(e.Packed()))
	}
	var buf bytes.Buffer
	if _, err := got.WriteTo(&buf); err != nil || !bytes.Equal(buf.Bytes(), body) {
		t.Fatalf("WriteTo: err=%v len=%d", err, buf.Len())
	}

	entries := c.Entries(0, true)
	if len(entries) != 1 || entries[0].BodySize != len(body) || !bytes.Equal(entries[0].Body, body) {
		t.Fatalf("snapshot must expose the decoded body")
	}

	if e := c.Set("small", 200, h, body[:100], 0); e.Packed() != nil {
		t.Fatal("body below compressMinBytes must stay plain")
	}
	if e := c.Set("ssz", 200, http.Header{"Content-Type": {"application/octet-stream"}}, body[:1000], 0); e.Packed() != nil {
		t.Fatal("octet-stream body must stay plain")
	}
	c.Delete("big")
	c.Delete("small")
	c.Delete("ssz")
	if used := c.store.(*MemoryStore).used; used != 0 {
		t.Fatalf("used after delete: got %d", used)
	}
}

func TestPackedPreviewBudget(t *testing.T) {
	c, err := New(netLabel(t), config.CacheConfig{CompressMinBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("a"), 1024)
	for _, key := range []string{"one", "two"} {
		c.Set(key, 200, nil, body, 0)
	}
	got := c.Preview(1, "one", len(body))
	if len(got) != 1 || got[0].Key != "one" || !bytes.Equal(got[0].Body, body) {
		t.Fatal("filter must precede limit and decode")
	}
	got = c.Preview(0, "", len(body))
	if len(got) != 2 || len(got[0].Body) != len(body) || got[1].Body != nil || got[1].BodySize != len(body) {
		t.Fatal("budget must cover the whole response")
	}
}

func TestFillInvalidation(t *testing.T) {
	c, err := New(netLabel(t), config.CacheConfig{CompressMinBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	old, finish := c.BeginFill("head")
	other, done := c.BeginFill("other")
	defer done()
	c.PurgeCollect(func(k string) bool { return k == "head" })
	fresh, end := c.BeginFill("head")
	defer end()
	body := bytes.Repeat([]byte("x"), 2048)
	c.SetIfCurrent("head", old, 200, nil, body, 0)
	finish()
	if c.Get("head") != nil {
		t.Fatal("purged fill restored")
	}
	c.SetIfCurrent("head", fresh, 200, nil, body, 0)
	c.SetIfCurrent("other", other, 200, nil, body, 0)
	if c.Get("head") == nil || c.Get("other") == nil {
		t.Fatal("valid fill lost")
	}
}
