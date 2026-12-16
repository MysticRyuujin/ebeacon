package cache

import (
	"container/list"
	"sync"
	"time"
)

// MemoryStore is an in-memory LRU cache with TTL expiration.
type MemoryStore struct {
	mu                            sync.Mutex
	items                         map[string]*list.Element
	lru                           *list.List
	maxSize                       int
	maxBytes, maxEntryBytes, used int64
	rejected                      uint64
}

// NewMemoryStore creates a MemoryStore with the given max entry count.
func NewMemoryStore(maxSize int) *MemoryStore {
	if maxSize <= 0 {
		maxSize = 2048
	}
	return &MemoryStore{
		items:   make(map[string]*list.Element, maxSize),
		lru:     list.New(),
		maxSize: maxSize,
	}
}

func (m *MemoryStore) Get(key string) (*Entry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	el, ok := m.items[key]
	if !ok {
		return nil, false
	}

	e := el.Value.(*Entry)
	if !e.expires.IsZero() && time.Now().After(e.expires) {
		m.remove(el)
		return nil, false
	}

	m.lru.MoveToFront(el)
	return e, true
}

func (m *MemoryStore) Set(key string, entry *Entry, ttl time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if el := m.items[key]; el != nil {
		m.remove(el)
	}
	size := int64(cap(entry.body))
	if (m.maxEntryBytes > 0 && size > m.maxEntryBytes) || (m.maxBytes > 0 && size > m.maxBytes) {
		m.rejected++
		return
	}
	for m.lru.Len() >= m.maxSize || (m.maxBytes > 0 && size > m.maxBytes-m.used) {
		m.remove(m.lru.Back())
	}
	m.used += size
	el := m.lru.PushFront(entry)
	m.items[key] = el
}

func (m *MemoryStore) remove(el *list.Element) {
	e := el.Value.(*Entry)
	m.used -= int64(cap(e.body))
	m.lru.Remove(el)
	delete(m.items, e.key)
}

func (m *MemoryStore) Delete(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if el, ok := m.items[key]; ok {
		m.remove(el)
	}
}

func (m *MemoryStore) PromoteIf(fn func(key string) bool) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Expired entries are swept as in Keys and Entries, so finality events
	// keep reclaiming memory the way the scan-based promotion did.
	now := time.Now()
	n := 0
	for el := m.lru.Front(); el != nil; {
		next := el.Next()
		e := el.Value.(*Entry)
		switch {
		case e.expires.IsZero():
		case now.After(e.expires):
			m.remove(el)
		case fn(e.key):
			e.expires = time.Time{}
			n++
		}
		el = next
	}
	return n
}

func (m *MemoryStore) Entries(limit int, includeBody bool) []*Entry {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	entries := make([]*Entry, 0, m.lru.Len())
	for el := m.lru.Front(); el != nil; {
		next := el.Next()
		entry := el.Value.(*Entry)
		if !entry.expires.IsZero() && now.After(entry.expires) {
			m.remove(el)
			el = next
			continue
		}
		entries = append(entries, cloneEntry(entry, includeBody))
		if limit > 0 && len(entries) >= limit {
			break
		}
		el = next
	}
	return entries
}

func (m *MemoryStore) Keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	keys := make([]string, 0, m.lru.Len())
	for el := m.lru.Front(); el != nil; {
		next := el.Next()
		entry := el.Value.(*Entry)
		if !entry.expires.IsZero() && now.After(entry.expires) {
			m.remove(el)
			el = next
			continue
		}
		keys = append(keys, entry.key)
		el = next
	}
	return keys
}

func (m *MemoryStore) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lru.Len()
}
