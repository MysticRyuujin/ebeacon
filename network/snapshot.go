package network

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/mysticryuujin/ebeacon/config"
)

var (
	validatorSet    = regexp.MustCompile("^/eth/v[0-9]+/beacon/states/[^/]+/validators/?$")
	debugState      = regexp.MustCompile("^/eth/v[0-9]+/debug/beacon/states/[^/]+/?$")
	errSnapshotBusy = errors.New("snapshot capacity exhausted")
	errSpool        = errors.New("snapshot spool")
)

func isSnapshot(method, path, query string, body []byte) bool {
	if method == http.MethodPost && validatorSet.MatchString(path) {
		var filter struct {
			IDs []string `json:"ids"`
		}
		return json.Unmarshal(body, &filter) != nil || len(filter.IDs) == 0
	}
	if method != http.MethodGet {
		return false
	}
	if debugState.MatchString(path) {
		return true
	}
	if !validatorSet.MatchString(path) {
		return false
	}
	q, err := url.ParseQuery(query)
	if err != nil {
		return true
	}
	for _, id := range q["id"] {
		if strings.Trim(id, " ,") != "" {
			return false
		}
	}
	return true
}

// SnapshotLimiter is shared by all networks. Only the singleflight leader takes a slot.
type SnapshotLimiter struct {
	slots   chan struct{}
	waiting chan struct{}
	wait    time.Duration
}

func NewSnapshotLimiter(s config.ServerConfig) *SnapshotLimiter {
	if s.MaxConcurrentSnapshots <= 0 {
		return nil
	}
	return &SnapshotLimiter{make(chan struct{}, s.MaxConcurrentSnapshots), make(chan struct{}, s.MaxConcurrentSnapshots), s.SnapshotQueueTimeout}
}

func (l *SnapshotLimiter) acquire(ctx context.Context) bool {
	select {
	case l.slots <- struct{}{}:
		metricSnapshotActive.Inc()
		return true
	default:
	}
	if l.wait == 0 {
		metricSnapshotRejected.WithLabelValues("busy").Inc()
		return false
	}
	select {
	case l.waiting <- struct{}{}:
		metricSnapshotWaiting.Inc()
		start := time.Now()
		defer func() {
			<-l.waiting
			metricSnapshotWaiting.Dec()
			metricSnapshotWait.Observe(time.Since(start).Seconds())
		}()
	default:
		metricSnapshotRejected.WithLabelValues("queue_full").Inc()
		return false
	}
	timer := time.NewTimer(l.wait)
	defer timer.Stop()
	select {
	case l.slots <- struct{}{}:
		metricSnapshotActive.Inc()
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		metricSnapshotRejected.WithLabelValues("timeout").Inc()
		return false
	}
}

func (l *SnapshotLimiter) release() {
	<-l.slots
	metricSnapshotActive.Dec()
}

// Spool unknown-length and decompressed responses before allocating the shared
// cache body. Read backwards so each copied region can leave the file cache.
func readSnapshot(resp *http.Response, limit int64, dir string) ([]byte, error) {
	f, err := os.CreateTemp(dir, "ebeacon-*")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errSpool, err)
	}

	// Unlink early so a killed process cannot leave a large file behind.
	if err := os.Remove(f.Name()); err != nil {
		defer func() { _ = f.Close(); _ = os.Remove(f.Name()) }()
	} else {
		defer f.Close() //nolint:errcheck
	}
	size, err := io.Copy(f, io.LimitReader(resp.Body, limit+1))
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return nil, fmt.Errorf("%w: %w", errSpool, err)
		}
		return nil, err
	}
	if size > limit {
		return nil, fmt.Errorf("upstream response body exceeds %d bytes", limit)
	}
	body := make([]byte, size)
	for end := size; end > 0; {
		start := max(0, end-(16<<20))
		if _, err := f.ReadAt(body[start:end], start); err != nil {
			return nil, fmt.Errorf("%w: %w", errSpool, err)
		}
		if err := f.Truncate(start); err != nil {
			return nil, fmt.Errorf("%w: %w", errSpool, err)
		}
		end = start
	}
	return finalizeResponseBody(resp.Header, body), nil
}
