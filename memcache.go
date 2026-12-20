package resilient

import (
	"container/list"
	"context"
	"sync"
)

// MemoryCache is an in-memory LRU Cache bounded by entry count and, optionally, total bytes held (see WithMaxBytes). Entries include the
// cache transport's Vary markers and URL generation records (see NewCacheTransport), so a cached URL takes at least
// two: its record and its response. A nil *MemoryCache is a valid, always-empty cache.
type MemoryCache struct {
	mu sync.Mutex
	// <= 0 means unlimited.
	maxEntries int

	// <= 0 means unlimited.
	maxBytes int64

	bytes int64
	// front = most recently used.
	ll *list.List

	items map[string]*list.Element
}

// WithMaxBytes bounds the total size of stored entries: their bodies, header fields, keys and other fields, plus a
// fixed overhead for each, so entries whose weight is in their headers, and those with nothing in them (Vary markers,
// URL generation records), count too. The size is an estimate of the memory an entry holds, not an exact measure. An
// entry larger than n on its own is not stored.
func WithMaxBytes(n int64) MemoryCacheOption {
	return func(m *MemoryCache) { m.maxBytes = n }
}

// NewMemoryCache returns a MemoryCache holding at most maxEntries entries (<= 0 for unlimited), Vary markers and URL
// generation records included.
func NewMemoryCache(maxEntries int, opts ...MemoryCacheOption) *MemoryCache {
	m := &MemoryCache{maxEntries: maxEntries, ll: list.New(), items: make(map[string]*list.Element)}
	for _, opt := range opts {
		opt(m)
	}

	return m
}

// Get implements [Cache], returning the entry stored for key.
func (m *MemoryCache) Get(_ context.Context, key string) (*CachedResponse, bool, error) {
	if m == nil {
		return nil, false, nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	el, ok := m.items[key]
	if !ok {
		return nil, false, nil
	}

	m.ll.MoveToFront(el)

	return el.Value.(*memEntry).resp, true, nil
}

// Set stores a copy of resp under key.
func (m *MemoryCache) Set(_ context.Context, key string, resp *CachedResponse) error {
	if m == nil {
		return nil
	}

	e := &memEntry{key: key, resp: resp.Clone(), size: memEntrySize(key, resp)}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.put(e)

	return nil
}

// Add stores a copy of resp under key unless key holds an entry already, and reports whether it did (see CacheAdder).
func (m *MemoryCache) Add(_ context.Context, key string, resp *CachedResponse) (bool, error) {
	if m == nil {
		return false, nil
	}

	e := &memEntry{key: key, resp: resp.Clone(), size: memEntrySize(key, resp)}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.items[e.key]; ok {
		return false, nil
	}

	m.put(e)

	return true, nil
}

// memEntrySize estimates the memory an entry for resp under key holds: its key, body, header fields and other strings,
// and memEntryOverhead for the structures around them.
func memEntrySize(key string, resp *CachedResponse) int64 {
	n := memEntryOverhead + len(key) + len(resp.Body) + len(resp.ETag) + len(resp.LastModified) + len(resp.Generation) +
		len(resp.URLGeneration)

	for name, values := range resp.Header {
		n += len(name)
		for _, v := range values {
			n += len(v)
		}
	}

	for _, f := range resp.VaryFields {
		n += len(f)
	}

	return int64(n)
}

// put stores e, replacing any entry under its key, and evicts the least recently used entries past the bounds. m.mu
// must be held.
func (m *MemoryCache) put(e *memEntry) {
	if el, ok := m.items[e.key]; ok {
		m.remove(el)
	}

	if m.maxBytes > 0 && e.size > m.maxBytes {
		return
	}

	m.items[e.key] = m.ll.PushFront(e)

	m.bytes += e.size
	for (m.maxEntries > 0 && m.ll.Len() > m.maxEntries) || (m.maxBytes > 0 && m.bytes > m.maxBytes) {
		m.remove(m.ll.Back())
	}
}

// Delete implements [Cache], removing the entry stored for key.
func (m *MemoryCache) Delete(_ context.Context, key string) error {
	if m == nil {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if el, ok := m.items[key]; ok {
		m.remove(el)
	}

	return nil
}

// Len reports the number of stored entries, Vary markers and URL generation records included.
func (m *MemoryCache) Len() int {
	if m == nil {
		return 0
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	return m.ll.Len()
}

func (m *MemoryCache) remove(el *list.Element) {
	e := m.ll.Remove(el).(*memEntry)
	delete(m.items, e.key)
	m.bytes -= e.size
}

// Clear removes every entry.
func (m *MemoryCache) Clear(context.Context) error {
	if m == nil {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.ll.Init()
	clear(m.items)
	m.bytes = 0

	return nil
}
