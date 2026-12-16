// Package cache provides a concurrent LRU+TTL response cache with
// finality-aware promotion for beacon chain data.
package cache

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mysticryuujin/ebeacon/config"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// defaultPolicies are applied when cache.enabled=true but no policies are configured.
// TTL=0 means cache forever. Entries are matched in order; first match wins.
//
// Finality-aware promotion: effectiveCacheTTL() in network.go promotes any entry
// whose path contains a numeric slot ≤ the current finalized slot to TTL=0
// regardless of the TTL set here, so short TTLs on block/header policies are safe —
// they apply only to head-relative data and automatically become permanent once the
// slot is finalized.
var defaultPolicies = []config.CachePolicy{
	// ── immutable chain constants ────────────────────────────────────────────
	// beacon/genesis is a true chain constant, identical across all clients.
	// config/spec, config/fork_schedule, and config/deposit_contract are
	// intentionally not cached: different consensus clients return different
	// field sets or value formats, so requests pass through to the selected upstream.
	{Pattern: `^/eth/v\d+/beacon/genesis$`, TTL: 0},

	// ── node metadata ────────────────────────────────────────────────────────
	{Pattern: `^/eth/v\d+/node/version$`, TTL: time.Hour},
	{Pattern: `^/eth/v\d+/node/identity$`, TTL: time.Hour},
	{Pattern: `^/eth/v\d+/node/peer_count$`, TTL: 15 * time.Second},
	{Pattern: `^/eth/v\d+/node/peers`, TTL: 30 * time.Second},
	{Pattern: `^/eth/v\d+/node/syncing$`, TTL: 5 * time.Second},
	// node/health is intentionally uncached so liveness checks remain fresh.

	// ── beacon blocks & headers ──────────────────────────────────────────────
	// Named block_ids (head, finalized, justified) use a short TTL that
	// effectiveCacheTTL() further shrinks to the remaining time in the current
	// Ethereum slot when genesisTime is configured on the network — ensuring
	// cached head data never crosses a slot boundary.
	//
	// Numeric slot IDs keep the full 12 s TTL and are auto-promoted to TTL=0
	// by effectiveCacheTTL() once the slot is finalized.
	{Pattern: `^/eth/v\d+/beacon/headers$`, TTL: 4 * time.Second},                                 // bare /headers = head
	{Pattern: `^/eth/v\d+/beacon/headers/(head|finalized|justified)$`, TTL: 4 * time.Second},      // named
	{Pattern: `^/eth/v\d+/beacon/headers/`, TTL: 12 * time.Second},                                // numeric (finality-promoted)
	{Pattern: `^/eth/v\d+/beacon/blocks/(head|finalized|justified)(/.*)?$`, TTL: 4 * time.Second}, // named
	{Pattern: `^/eth/v\d+/beacon/blocks/[^/]+/root$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/blocks/[^/]+/attestations$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/blocks/`, TTL: 12 * time.Second},                                         // numeric (finality-promoted)
	{Pattern: `^/eth/v\d+/beacon/blinded_blocks/(head|finalized|justified)(/.*)?$`, TTL: 4 * time.Second}, // named
	{Pattern: `^/eth/v\d+/beacon/blinded_blocks/`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/blobs/(head|finalized|justified)(/.*)?$`, TTL: 4 * time.Second}, // named
	{Pattern: `^/eth/v\d+/beacon/blobs/`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/blob_sidecars/(head|finalized|justified)(/.*)?$`, TTL: 4 * time.Second}, // named
	{Pattern: `^/eth/v\d+/beacon/blob_sidecars/`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/execution_payload_envelopes/(head|finalized|justified)$`, TTL: 4 * time.Second}, // named
	{Pattern: `^/eth/v\d+/beacon/execution_payload_envelopes/[^/]+$`, TTL: 12 * time.Second},

	// ── beacon rewards ───────────────────────────────────────────────────────
	// Block-scoped rewards become immutable once the referenced slot finalizes.
	// Epoch-scoped rewards are promoted to TTL=0 once the epoch itself is finalized.
	{Pattern: `^/eth/v\d+/beacon/rewards/blocks/[^/]+$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/rewards/sync_committee/[^/]+$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/rewards/attestations/[^/]+$`, TTL: 30 * time.Second},

	// ── beacon state sub-resources ───────────────────────────────────────────
	// Named state IDs (head, finalized, justified) get a short TTL subject to
	// slot-boundary alignment. Numeric state IDs get 12 s and are finality-promoted.
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/root$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/root$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/fork$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/fork$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/finality_checkpoints$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/finality_checkpoints$`, TTL: 12 * time.Second},
	// Validator lookups dominate public read traffic; keep head-relative data short
	// while finalized numeric state_ids auto-promote to permanent entries.
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/validators(?:/[^/]+)?$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/validators(?:/[^/]+)?$`, TTL: 6 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/validator_balances$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/validator_balances$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/committees$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/committees$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/sync_committees$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/sync_committees$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/pending_deposits$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/pending_deposits$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/pending_consolidations$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/pending_consolidations$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/pending_partial_withdrawals$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/pending_partial_withdrawals$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/randao$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/randao$`, TTL: 12 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/(head|finalized|justified)/proposer_lookahead$`, TTL: 4 * time.Second},
	{Pattern: `^/eth/v\d+/beacon/states/[^/]+/proposer_lookahead$`, TTL: 12 * time.Second},

	// ── validator duties ──────────────────────────────────────────────────────
	// Proposer duties are epoch-scoped and become immutable once the epoch finalizes.
	{Pattern: `^/eth/v\d+/validator/duties/proposer/[^/]+$`, TTL: 30 * time.Second},
}

// Entry holds a cached HTTP response.
type Entry struct {
	key     string
	status  int
	headers http.Header
	body    []byte
	// packed replaces body with a zstd frame; size is the body length it encodes.
	packed  []byte
	size    int
	created time.Time
	expires time.Time // zero = never expires

	gzipOnce sync.Once
	gzipBody []byte
	zstdOnce sync.Once
	zstdBody []byte
}

// Snapshot is a serializable view of a cached response entry.
type Snapshot struct {
	Key      string
	Status   int
	Headers  http.Header
	Body     []byte
	BodySize int
	Created  time.Time
	Expires  time.Time
}

// policy is a compiled cache policy.
type policy struct {
	re      *regexp.Regexp
	ttl     time.Duration
	methods map[string]bool
}

type fill struct {
	generation uint64
	users      int
}

// Cache is a concurrent LRU cache keyed by request signature.
type Cache struct {
	fillsMu    sync.RWMutex
	fills      map[string]*fill
	generation uint64
	store      Store
	policies   []policy
	// packMinBytes is the smallest body stored as zstd; zero stores every body as is.
	packMinBytes int64

	metricHits   prometheus.Counter
	metricMisses prometheus.Counter
	metricSize   prometheus.Gauge
	// sizeRefreshedAt rate-limits the size refresh on the hit path.
	sizeRefreshedAt atomic.Int64
}

// New creates a Cache from the given config. networkID is used for metric labels.
func New(networkID string, cfg config.CacheConfig) (*Cache, error) {
	policies := cfg.Policies
	if len(policies) == 0 {
		policies = defaultPolicies
	}

	compiled := make([]policy, 0, len(policies))
	for _, p := range policies {
		re, err := regexp.Compile(p.Pattern)
		if err != nil {
			return nil, fmt.Errorf("cache policy pattern %q: %w", p.Pattern, err)
		}
		methods := make(map[string]bool)
		for _, m := range p.Methods {
			methods[strings.ToUpper(m)] = true
		}
		if len(methods) == 0 {
			methods["GET"] = true
			methods["HEAD"] = true
		}
		compiled = append(compiled, policy{re: re, ttl: p.TTL, methods: methods})
	}

	var store Store
	switch cfg.Driver {
	case "redis":
		if cfg.Redis == nil {
			return nil, fmt.Errorf("redis config required when driver=redis")
		}
		rs, err := NewRedisStore(cfg.Redis)
		if err != nil {
			return nil, fmt.Errorf("redis cache: %w", err)
		}
		store = rs
	default:
		mem := NewMemoryStore(cfg.MaxSize)
		mem.maxBytes, mem.maxEntryBytes = cfg.MaxBytes, cfg.MaxEntryBytes
		promauto.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "ebeacon_cache_body_bytes", Help: "Allocated capacity of response bodies in the memory cache, excluding memoized gzip and zstd copies.",
			ConstLabels: prometheus.Labels{"network": networkID},
		}, func() float64 { mem.mu.Lock(); defer mem.mu.Unlock(); return float64(mem.used) })
		promauto.NewCounterFunc(prometheus.CounterOpts{
			Name:        "ebeacon_cache_rejected_entries_total",
			Help:        "Memory cache insertions rejected because the body exceeds a byte limit.",
			ConstLabels: prometheus.Labels{"network": networkID},
		}, func() float64 {
			mem.mu.Lock()
			defer mem.mu.Unlock()
			return float64(mem.rejected)
		})
		store = mem
	}

	c := &Cache{
		store:        store,
		policies:     compiled,
		packMinBytes: cfg.CompressMinBytes,
	}

	c.metricHits = promauto.NewCounter(prometheus.CounterOpts{
		Name:        "ebeacon_cache_hits_total",
		Help:        "Cache hits",
		ConstLabels: prometheus.Labels{"network": networkID},
	})
	c.metricMisses = promauto.NewCounter(prometheus.CounterOpts{
		Name:        "ebeacon_cache_misses_total",
		Help:        "Cache misses",
		ConstLabels: prometheus.Labels{"network": networkID},
	})
	c.metricSize = promauto.NewGauge(prometheus.GaugeOpts{
		Name:        "ebeacon_cache_size",
		Help:        "Number of entries currently in cache",
		ConstLabels: prometheus.Labels{"network": networkID},
	})

	return c, nil
}

// Policy returns the matching cache policy for the given method and path, or nil.
func (c *Cache) Policy(method, path string) *policy {
	upper := strings.ToUpper(method)
	for i := range c.policies {
		p := &c.policies[i]
		if !p.methods[upper] {
			continue
		}
		if p.re.MatchString(path) {
			return p
		}
	}
	return nil
}

// Get retrieves a cached entry. Returns nil if not found or expired.
func (c *Cache) Get(key string) *Entry {
	e, ok := c.store.Get(key)
	if !ok {
		c.metricMisses.Inc()
		return nil
	}
	c.metricHits.Inc()
	// Hits do not change the size, but hit-only traffic (for example Redis
	// entries left by another instance) would otherwise leave the gauge stale.
	now := time.Now().UnixNano()
	if last := c.sizeRefreshedAt.Load(); now-last >= int64(time.Second) && c.sizeRefreshedAt.CompareAndSwap(last, now) {
		c.metricSize.Set(float64(c.store.Len()))
	}
	return e
}

// BeginFill tracks invalidation even when a miss has no stored entry yet.
// Call finish after the request completes, including on error.
func (c *Cache) BeginFill(key string) (generation uint64, finish func()) {
	c.fillsMu.Lock()
	defer c.fillsMu.Unlock()
	if c.fills == nil {
		c.fills = make(map[string]*fill)
	}
	f := c.fills[key]
	if f == nil {
		c.generation++
		f = &fill{generation: c.generation}
		c.fills[key] = f
	}
	f.users++
	return f.generation, func() {
		c.fillsMu.Lock()
		defer c.fillsMu.Unlock()
		f.users--
		if f.users == 0 && c.fills[key] == f {
			delete(c.fills, key)
		}
	}
}

// Set stores a response under the given key with the given TTL and returns the
// entry, which the store may have declined. TTL=0 means the entry never expires.
func (c *Cache) Set(key string, status int, headers http.Header, body []byte, ttl time.Duration) *Entry {
	generation, finish := c.BeginFill(key)
	defer finish()
	return c.SetIfCurrent(key, generation, status, headers, body, ttl)
}

// SetIfCurrent returns the prepared response even if a purge prevented storage.
func (c *Cache) SetIfCurrent(key string, generation uint64, status int, headers http.Header, body []byte, ttl time.Duration) *Entry {
	now := time.Now()
	e := &Entry{key: key, status: status, headers: headers.Clone(), body: body, created: now}
	if ttl > 0 {
		e.expires = now.Add(ttl)
	}
	// Binary and already encoded bodies are served as is, so packing them
	// would only add a decode to every hit.
	if c.packMinBytes > 0 && int64(len(body)) >= c.packMinBytes && headers.Get("Content-Encoding") == "" &&
		!strings.HasPrefix(strings.ToLower(headers.Get("Content-Type")), "application/octet-stream") {
		if z := Zstd(body); len(z) < len(body) {
			e.body, e.packed, e.size = nil, z, len(body)
		}
	}
	c.fillsMu.RLock()
	defer c.fillsMu.RUnlock()
	if f := c.fills[key]; f == nil || f.generation != generation {
		return e
	}
	c.store.Set(key, e, ttl)
	c.metricSize.Set(float64(c.store.Len()))
	return e
}

// PromoteIf promotes all non-expired entries whose key satisfies fn to TTL=0
// (cached forever) and returns the number of entries promoted.
func (c *Cache) PromoteIf(fn func(key string) bool) int {
	return c.store.PromoteIf(fn)
}

// Delete removes an entry from the cache.
func (c *Cache) Delete(key string) {
	c.fillsMu.Lock()
	defer c.fillsMu.Unlock()
	delete(c.fills, key)
	c.store.Delete(key)
	c.metricSize.Set(float64(c.store.Len()))
}

// PurgeCollect removes all non-expired entries whose key satisfies fn, returns
// the number of entries deleted and the keys that were purged.
func (c *Cache) PurgeCollect(fn func(key string) bool) (int, []string) {
	c.fillsMu.Lock()
	defer c.fillsMu.Unlock()
	for key := range c.fills {
		if fn(key) {
			delete(c.fills, key)
		}
	}
	var keys []string
	for _, key := range c.store.Keys() {
		if fn(key) {
			c.store.Delete(key)
			keys = append(keys, key)
		}
	}
	if len(keys) > 0 {
		c.metricSize.Set(float64(c.store.Len()))
	}
	return len(keys), keys
}

// Entries returns up to limit cached entries as snapshots. limit <= 0 means all available entries.
// Bodies are only copied into the snapshots when includeBody is true.
func (c *Cache) Entries(limit int, includeBody bool) []Snapshot {
	return c.preview(limit, "", includeBody, -1)
}

// Preview filters entries before decoding and limits the total uncompressed bytes.
func (c *Cache) Preview(limit int, key string, budget int) []Snapshot {
	return c.preview(limit, key, budget > 0, budget)
}

func (c *Cache) preview(limit int, key string, includeBody bool, budget int) []Snapshot {
	scanLimit := limit
	if key != "" {
		scanLimit = 0
	}
	entries := c.store.Entries(scanLimit, false)
	out := make([]Snapshot, 0, len(entries))
	for _, entry := range entries {
		if entry == nil || (key != "" && entry.key != key) {
			continue
		}
		snapshot := Snapshot{
			Key:      entry.key,
			Status:   entry.status,
			Headers:  entry.headers.Clone(),
			BodySize: entry.Size(),
			Created:  entry.created,
			Expires:  entry.expires,
		}
		if includeBody && (budget < 0 || entry.Size() <= budget) {
			if budget >= 0 {
				budget -= entry.Size()
			}
			if entry.packed == nil {
				snapshot.Body = append([]byte(nil), entry.body...)
			}
			// The store hands back packed bodies as is, so the decode runs outside its lock.
			if entry.packed != nil {
				snapshot.Body, _ = zstdDecoder.DecodeAll(entry.packed, make([]byte, 0, entry.size))
			}
		}
		out = append(out, snapshot)
	}
	return out
}

// Size returns the number of entries in the cache.
func (c *Cache) Size() int {
	return c.store.Len()
}

// Status returns the cached HTTP status.
func (e *Entry) Status() int { return e.status }

// Body returns the cached body bytes. It is nil for a packed entry.
func (e *Entry) Body() []byte { return e.body }

// GzipBody returns the body compressed by compress. A memory-store entry is
// shared across hits, so it compresses once instead of on every hit.
func (e *Entry) GzipBody(compress func([]byte) []byte) []byte {
	e.gzipOnce.Do(func() { e.gzipBody = compress(e.body) })
	return e.gzipBody
}

// Headers returns the cached response headers.
func (e *Entry) Headers() http.Header { return e.headers }

func cloneEntry(e *Entry, includeBody bool) *Entry {
	if e == nil {
		return nil
	}
	c := &Entry{
		key:     e.key,
		status:  e.status,
		headers: e.headers.Clone(),
		body:    e.body,
		packed:  e.packed,
		size:    e.size,
		created: e.created,
		expires: e.expires,
	}
	if includeBody && e.packed == nil {
		c.body = append([]byte(nil), e.body...)
	}
	return c
}

// TTL returns how long this policy caches responses.
func (p *policy) TTL() time.Duration { return p.ttl }
