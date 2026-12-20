package resilient

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMemoryCacheGetSetDelete(t *testing.T) {
	m := NewMemoryCache(10)
	_, ok := mustGet(t, m, "a")
	require.False(t, ok, "hit on empty cache")
	mustSet(t, m, "a", entry("one"))
	got, ok := mustGet(t, m, "a")
	require.True(t, ok, "Get after Set")
	require.Equal(t, "one", string(got.Body), "Body")
	require.Equal(t, `"one"`, got.ETag, "ETag")
	require.NoError(t, m.Delete(context.Background(), "a"))
	_, ok = mustGet(t, m, "a")
	require.False(t, ok, "entry survived Delete")
	require.Zero(t, m.Len(), "Len after Delete")
	require.NoError(t, m.Delete(context.Background(), "missing"), "Delete missing")
}

func TestMemoryCacheEvictsLRUByEntries(t *testing.T) {
	m := NewMemoryCache(2)
	mustSet(t, m, "a", entry("a"))
	mustSet(t, m, "b", entry("b"))
	mustGet(t, m, "a")
	mustSet(t, m, "c", entry("c"))
	_, ok := mustGet(t, m, "b")
	assert.False(t, ok, "b should have been evicted")

	for _, k := range []string{"a", "c"} {
		_, ok := mustGet(t, m, k)
		assert.True(t, ok, "%s missing", k)
	}
}

func TestMemoryCacheEvictsByBytes(t *testing.T) {
	size := memEntrySize("a", entry("aaaa"))
	m := NewMemoryCache(0, WithMaxBytes(2*size+size/2))
	mustSet(t, m, "a", entry("aaaa"))
	mustSet(t, m, "b", entry("bbbb"))
	mustSet(t, m, "c", entry("cccc"))
	_, ok := mustGet(t, m, "a")
	assert.False(t, ok, "a should have been evicted to fit two entries")
	assert.Equal(t, 2, m.Len(), "Len")
}

func TestMemoryCacheRejectsOversizeEntry(t *testing.T) {
	m := NewMemoryCache(0, WithMaxBytes(memEntrySize("a", entry("abc"))))
	mustSet(t, m, "a", entry("abc"))

	_, ok := mustGet(t, m, "a")
	require.True(t, ok, "an entry of exactly the limit is stored")

	mustSet(t, m, "a", entry("toolong"))
	_, ok = mustGet(t, m, "a")
	assert.False(t, ok, "oversize replacement should remove the stale entry and not be stored")
}

func TestMemoryCacheReplaceKeepsAccounting(t *testing.T) {
	m := NewMemoryCache(0, WithMaxBytes(2*memEntrySize("a", entry("aaaa"))))
	mustSet(t, m, "a", entry("aaaa"))
	mustSet(t, m, "a", entry("bbbb"))
	mustSet(t, m, "b", entry("cccc"))
	assert.Equal(t, 2, m.Len(), "Len (replacing a key must not double-count bytes)")
}

func TestMemoryCacheCopiesOnSet(t *testing.T) {
	m := NewMemoryCache(10)
	e := entry("abc")
	mustSet(t, m, "a", e)
	e.Body[0] = 'X'
	e.Header.Set("X", "changed")

	got, _ := mustGet(t, m, "a")
	assert.Equal(t, "abc", string(got.Body), "stored entry Body mutated via caller's value")
	assert.Equal(t, "abc", got.Header.Get("X"), "stored entry Header mutated via caller's value")
}

func TestCachedResponseClone(t *testing.T) {
	e := entry("abc")
	c := e.Clone()
	c.Body[0] = 'X'
	c.Header.Set("X", "changed")
	assert.Equal(t, "abc", string(e.Body), "Clone shares Body memory with the original")
	assert.Equal(t, "abc", e.Header.Get("X"), "Clone shares Header memory with the original")
}

func TestMemoryCacheConcurrent(t *testing.T) {
	m := NewMemoryCache(16, WithMaxBytes(1024))

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for i := range 200 {
				key := fmt.Sprintf("k%d", (g*7+i)%32)
				_ = m.Set(context.Background(), key, entry(key))

				_, _, _ = m.Get(context.Background(), key)
				if i%10 == 0 {
					_ = m.Delete(context.Background(), key)
				}
			}
		}()
	}

	wg.Wait()
	assert.LessOrEqual(t, m.Len(), 16, "Len exceeds maxEntries")
}

func TestMemoryCacheNilReceiver(t *testing.T) {
	var m *MemoryCache

	_, ok, err := m.Get(context.Background(), "k")
	assert.NoError(t, err, "Get")
	assert.False(t, ok, "Get: want miss")
	assert.NoError(t, m.Set(context.Background(), "k", entry("v")), "Set")
	assert.NoError(t, m.Delete(context.Background(), "k"), "Delete")
	assert.Zero(t, m.Len(), "Len")
}

func TestMemoryCacheMaxBytesCountsHeaders(t *testing.T) {
	m := NewMemoryCache(0, WithMaxBytes(1<<20))
	big := strings.Repeat("h", 100<<10)

	for i := range 100 {
		require.NoError(t, m.Set(context.Background(), fmt.Sprintf("k%d", i),
			&CachedResponse{StatusCode: http.StatusOK, Header: http.Header{"X-Big": {big}}}))
	}

	assert.LessOrEqual(t, m.Len(), 10, "1 MiB holds at most 10 entries with 100 KiB of headers each")
}

func TestMemoryCacheMaxBytesCountsEmptyEntries(t *testing.T) {
	m := NewMemoryCache(0, WithMaxBytes(64<<10))

	for i := range 100_000 {
		require.NoError(t, m.Set(context.Background(), fmt.Sprintf("k%d", i), &CachedResponse{StatusCode: http.StatusNoContent}))
	}

	assert.Less(t, m.Len(), 1000, "64 KiB holds fewer than 1000 entries")
}

var _ Cache = (*MemoryCache)(nil)

func entry(body string) *CachedResponse {
	return &CachedResponse{ETag: `"` + body + `"`, StatusCode: 200, Header: http.Header{"X": {body}}, Body: []byte(body)}
}

func mustGet(t *testing.T, c Cache, key string) (*CachedResponse, bool) {
	t.Helper()

	r, ok, err := c.Get(context.Background(), key)
	require.NoError(t, err, "Get(%q)", key)

	return r, ok
}

func mustSet(t *testing.T, c Cache, key string, r *CachedResponse) {
	t.Helper()
	require.NoError(t, c.Set(context.Background(), key, r), "Set(%q)", key)
}
