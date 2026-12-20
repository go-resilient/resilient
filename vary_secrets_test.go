package resilient

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheVaryDoesNotPersistRequestHeaderValues(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Vary": "Accept, authorization, Cookie, X-Api-Key"}}
	url := newSemOrigin(t, o)
	cache := &encodingCache{MemoryCache: NewMemoryCache(10)}
	hc, _, _ := semClient(cache)
	header := []string{
		"Accept", "application/json",
		"Authorization", "Bearer TOKEN-SECRET",
		"Cookie", "sid=SESSION-SECRET",
		"X-Api-Key", "KEY-SECRET",
	}
	doGet(t, hc, url, header...)
	resp, body := doGet(t, hc, url, header...)
	require.True(t, FromCache(resp), "want the variant revalidated")
	require.Equal(t, "hello", body, "want the variant revalidated")

	sets, dumps := cache.recorded()
	require.Len(t, sets, 3, "want marker, variant and refreshed variant")

	for i := range sets {
		for _, secret := range []string{"TOKEN-SECRET", "SESSION-SECRET", "KEY-SECRET"} {
			assert.NotContains(t, string(sets[i]), secret, "encoded Set #%d", i)
			assert.NotContains(t, dumps[i], secret, "CachedResponse passed to Set #%d", i)
		}
	}
}

func TestDiskCacheVaryNoSecretsOnDisk(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Vary": "Cookie"}}
	url := newSemOrigin(t, o)
	dir := t.TempDir()
	c := fastClient(WithETagCache(newDisk(t, dir, 0)))

	body, xc := getAs(t, c, url, "Cookie", "sid=SESSION-SECRET")
	require.Equal(t, "hello", body, "first GET")
	require.NotEqual(t, "HIT", xc, "first GET: want a network 200")
	assertNoFileContains(t, dir, "SESSION-SECRET")

	body, xc = getAs(t, c, url, "Cookie", "sid=SESSION-SECRET")
	require.Equal(t, "hello", body, "same cookie")
	require.Equal(t, "HIT", xc, "same cookie")

	hits, cond := o.stats()
	require.Equal(t, 2, hits, "same cookie: conditionals=%q", cond)
	require.Equal(t, `"v1"|`, cond[1], "same cookie: want one If-None-Match revalidation")

	body, xc = getAs(t, c, url, "Cookie", "sid=OTHER-SESSION")
	require.Equal(t, "hello", body, "other cookie")
	require.NotEqual(t, "HIT", xc, "other cookie: want a miss")

	hits, cond = o.stats()
	require.Equal(t, 3, hits, "other cookie: conditionals=%q", cond)
	require.Equal(t, "|", cond[2], "other cookie: want an unconditional request")
	assertNoFileContains(t, dir, "SESSION-SECRET", "OTHER-SESSION")
}

func TestRedisCacheVaryNoSecrets(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Vary": "Authorization"}}
	url := newSemOrigin(t, o)
	fr := newFakeRedis()
	c := fastClient(WithMiddleware(BearerAuth(staticToken("TOKEN-SECRET"))), WithETagCache(NewRedisCache(fr)))

	getAs(t, c, url)
	body, xc := getAs(t, c, url)
	require.Equal(t, "hello", body, "second GET")
	require.Equal(t, "HIT", xc, "second GET")
	fr.mu.Lock()
	defer fr.mu.Unlock()

	require.Len(t, fr.data, 3, "want the URL's generation record, the marker and the variant")

	for k, v := range fr.data {
		assert.NotContains(t, string(v), "TOKEN-SECRET", "redis value %s contains the bearer token", k)
	}
}

func TestLegacyVaryMemberDroppedOnRefresh(t *testing.T) {
	o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Vary": "Cookie"}}
	url := newSemOrigin(t, o)
	fr := newFakeRedis()
	c := fastClient(WithETagCache(NewRedisCache(fr)))
	getAs(t, c, url, "Cookie", "sid=SESSION-SECRET")

	fr.mu.Lock()
	legacy := 0

	for k, v := range fr.data {
		if nv := withLegacyVary(t, v, `{"Cookie":["sid=SESSION-SECRET"]}`); string(nv) != string(v) {
			fr.data[k] = nv
			legacy++
		}
	}
	fr.mu.Unlock()
	require.Equal(t, 1, legacy, "want exactly the variant rewritten")

	body, xc := getAs(t, c, url, "Cookie", "sid=SESSION-SECRET")
	require.Equal(t, "hello", body, "want the legacy variant served as a HIT")
	require.Equal(t, "HIT", xc, "want the legacy variant served as a HIT")
	fr.mu.Lock()
	defer fr.mu.Unlock()

	for k, v := range fr.data {
		assert.NotContains(t, string(v), "SESSION-SECRET",
			"redis value %s still holds the cookie after the variant was refreshed", k)
	}
}

type encodingCache struct {
	*MemoryCache
	mu    sync.Mutex
	sets  [][]byte
	dumps []string
}

func (c *encodingCache) Set(ctx context.Context, key string, r *CachedResponse) error {
	data, err := EncodeCachedResponse(key, r)
	if err != nil {
		return err
	}

	c.mu.Lock()
	c.sets = append(c.sets, data)
	c.dumps = append(c.dumps, fmt.Sprintf("%#v", *r))
	c.mu.Unlock()

	return c.MemoryCache.Set(ctx, key, r)
}

func (c *encodingCache) recorded() ([][]byte, []string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return append([][]byte(nil), c.sets...), append([]string(nil), c.dumps...)
}

func assertNoFileContains(t *testing.T, dir string, secrets ...string) {
	t.Helper()

	files := 0
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}

		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}

		files++

		for _, s := range secrets {
			assert.NotContains(t, string(data), s, "%s contains %q", path, s)
		}

		return nil
	})
	require.NoError(t, err)
	require.NotZero(t, files, "no files under %s", dir)
}

func withLegacyVary(t *testing.T, data []byte, vary string) []byte {
	t.Helper()

	n := binary.BigEndian.Uint32(data[4:8])

	var meta map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data[codecHeader:codecHeader+n], &meta))

	if string(meta["statusCode"]) == "0" {
		return data
	}

	meta["vary"] = json.RawMessage(vary)
	m, err := json.Marshal(meta)
	require.NoError(t, err)

	return codecFrame(t, -1, m, data[codecHeader+int(n):])
}
