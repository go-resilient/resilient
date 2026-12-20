package resilient

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDiskCacheRoundTrip(t *testing.T) {
	dir := t.TempDir()
	d := newDisk(t, dir, 0)
	ctx := context.Background()
	_, ok, err := d.Get(ctx, "k")
	require.NoError(t, err, "empty cache")
	require.False(t, ok, "empty cache")

	want := fullEntry()
	require.NoError(t, d.Set(ctx, "k", want))
	got, ok, err := d.Get(ctx, "k")
	require.NoError(t, err)
	require.True(t, ok)
	assertSameEntry(t, got, want)

	reopened := newDisk(t, dir, 0)
	got, ok, _ = reopened.Get(ctx, "k")
	require.True(t, ok, "entry not persisted across instances")
	require.Equal(t, 1, reopened.Len(), "entry not persisted across instances")
	assertSameEntry(t, got, want)

	require.NoError(t, d.Delete(ctx, "k"))
	_, ok, _ = d.Get(ctx, "k")
	require.False(t, ok, "entry survived Delete")
	require.Equal(t, 0, d.Len(), "entry survived Delete")
	require.NoError(t, d.Delete(ctx, "missing"), "Delete missing")
}

func TestDiskCachePermissions(t *testing.T) {
	dir := t.TempDir()
	d := newDisk(t, dir, 0)
	_ = d.Set(context.Background(), "k", fullEntry())

	path := diskPath(dir, "k")
	fi, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), fi.Mode().Perm(), "file mode")

	di, err := os.Stat(filepath.Dir(path))
	require.NoError(t, err)
	require.Zero(t, di.Mode().Perm()&0o077, "dir mode %v; want no group/other access", di.Mode().Perm())
}

func TestDiskCacheEvictsLeastRecentlyUsed(t *testing.T) {
	dir := t.TempDir()
	e := fullEntry()
	size := entrySize(t, "k1", e)
	d := newDisk(t, dir, 2*size)
	ctx := context.Background()
	_ = d.Set(ctx, "k1", e)
	_ = d.Set(ctx, "k2", e)
	_, _, _ = d.Get(ctx, "k1")
	_ = d.Set(ctx, "k3", e)
	_, ok, _ := d.Get(ctx, "k2")
	assert.False(t, ok, "k2 should have been evicted")

	_, err := os.Stat(diskPath(dir, "k2"))
	assert.ErrorIs(t, err, fs.ErrNotExist, "k2's file still exists")

	for _, k := range []string{"k1", "k3"} {
		_, ok, _ := d.Get(ctx, k)
		assert.True(t, ok, "%s missing", k)
	}
}

func TestDiskCacheRejectsOversizeEntry(t *testing.T) {
	dir := t.TempDir()
	small := &CachedResponse{StatusCode: 200, Body: []byte("x")}
	d := newDisk(t, dir, entrySize(t, "k", small))
	ctx := context.Background()
	_ = d.Set(ctx, "k", small)
	_ = d.Set(ctx, "k", fullEntry())
	_, ok, _ := d.Get(ctx, "k")
	require.False(t, ok, "oversize replacement should remove the old entry")
	require.Equal(t, 0, d.Len(), "oversize replacement should store nothing")
}

func TestDiskCacheCorruptAndMismatchedFiles(t *testing.T) {
	dir := t.TempDir()
	d := newDisk(t, dir, 0)
	ctx := context.Background()

	_ = d.Set(ctx, "k", fullEntry())
	_ = os.WriteFile(diskPath(dir, "k"), []byte("garbage"), 0o600)

	_, ok, err := d.Get(ctx, "k")
	require.NoError(t, err, "corrupt file")
	require.False(t, ok, "corrupt file: want a miss")

	_, err = os.Stat(diskPath(dir, "k"))
	assert.ErrorIs(t, err, fs.ErrNotExist, "corrupt file not removed")

	other, _ := EncodeCachedResponse("other", fullEntry())

	_ = os.MkdirAll(filepath.Dir(diskPath(dir, "k")), 0o700)
	_ = os.WriteFile(diskPath(dir, "k"), other, 0o600)

	_, ok, err = d.Get(ctx, "k")
	require.NoError(t, err, "mismatched key")
	require.False(t, ok, "mismatched key: want a miss")
}

func TestDiskCacheFileRemovedExternally(t *testing.T) {
	dir := t.TempDir()
	d := newDisk(t, dir, 0)
	ctx := context.Background()
	_ = d.Set(ctx, "k", fullEntry())

	os.Remove(diskPath(dir, "k"))

	_, ok, err := d.Get(ctx, "k")
	require.NoError(t, err)
	require.False(t, ok, "a missing file is a miss")
	require.Equal(t, 0, d.Len(), "a missing file leaves the index")
}

func TestDiskCacheStartup(t *testing.T) {
	dir := t.TempDir()
	e := fullEntry()
	size := entrySize(t, "old", e)
	first := newDisk(t, dir, 0)
	ctx := context.Background()
	_ = first.Set(ctx, "old", e)
	_ = first.Set(ctx, "new", e)

	past := time.Now().Add(-time.Hour)
	_ = os.Chtimes(diskPath(dir, "old"), past, past)
	tmp := filepath.Join(dir, "ab", ".tmp-crashed")
	_ = os.MkdirAll(filepath.Dir(tmp), 0o700)
	_ = os.WriteFile(tmp, []byte("partial"), 0o600)
	_ = os.WriteFile(filepath.Join(dir, "README"), []byte("not an entry"), 0o600)

	d := newDisk(t, dir, size)
	_, err := os.Stat(tmp)
	assert.ErrorIs(t, err, fs.ErrNotExist, "leftover temp file not removed")

	_, ok, _ := d.Get(ctx, "old")
	assert.False(t, ok, "the least recently modified entry should have been evicted at start-up")
	_, ok, _ = d.Get(ctx, "new")
	assert.True(t, ok, "newest entry missing")
	assert.Equal(t, 1, d.Len())

	_, err = os.Stat(filepath.Join(dir, "README"))
	assert.NoError(t, err, "start-up removed a file that isn't a cache entry")
}

func TestDiskCacheConcurrent(t *testing.T) {
	dir := t.TempDir()
	d := newDisk(t, dir, 20*entrySize(t, "k00", fullEntry()))

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			ctx := context.Background()

			for i := range 100 {
				key := fmt.Sprintf("k%02d", (g*7+i)%30)
				switch i % 3 {
				case 0:
					assert.NoError(t, d.Set(ctx, key, fullEntry()))
				case 1:
					_, _, err := d.Get(ctx, key)
					assert.NoError(t, err)
				default:
					assert.NoError(t, d.Delete(ctx, key))
				}
			}
		}()
	}

	wg.Wait()
}

func TestDiskCacheIntegration(t *testing.T) {
	backendIntegration(t, func(t *testing.T) Cache { return newDisk(t, t.TempDir(), 0) })
}

func TestDiskCacheSymlinkedDir(t *testing.T) {
	real := t.TempDir()

	link := filepath.Join(t.TempDir(), "cache")
	if err := os.Symlink(real, link); err != nil {
		t.Skip("symlinks unavailable:", err)
	}

	e := fullEntry()
	size := entrySize(t, "old", e)
	first := newDisk(t, link, 0)
	ctx := context.Background()
	_ = first.Set(ctx, "old", e)
	_ = first.Set(ctx, "new", e)

	past := time.Now().Add(-time.Hour)
	_ = os.Chtimes(diskPath(real, "old"), past, past)
	tmp := filepath.Join(real, "ab", ".tmp-crashed")
	_ = os.MkdirAll(filepath.Dir(tmp), 0o700)
	_ = os.WriteFile(tmp, []byte("partial"), 0o600)

	d := newDisk(t, link, size)
	assert.Equal(t, 1, d.Len(), "the start-up scan must follow a symlinked cache dir")

	_, err := os.Stat(tmp)
	assert.ErrorIs(t, err, fs.ErrNotExist, "leftover temp file not removed through the symlink")

	_, ok, _ := d.Get(ctx, "old")
	assert.False(t, ok, "oldest entry not evicted at start-up")
}

func TestDiskCacheIgnoresForeignDirectories(t *testing.T) {
	dir := t.TempDir()
	foreign := filepath.Join(dir, "other-app", "nested", ".tmp-theirs")
	_ = os.MkdirAll(filepath.Dir(foreign), 0o700)
	_ = os.WriteFile(foreign, []byte("not ours"), 0o600)

	locked := filepath.Join(dir, "locked")
	_ = os.Mkdir(locked, 0o000)

	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })

	_, err := NewDiskCache(dir, 0)
	require.NoError(t, err, "an unrelated unreadable directory must not break start-up")
	_, err = os.Stat(foreign)
	assert.NoError(t, err, "start-up deleted another application's file")
}

var _ Cache = (*DiskCache)(nil)

func backendIntegration(t *testing.T, newCache func(t *testing.T) Cache) {
	t.Run("304 revalidation", func(t *testing.T) {
		o := &semOrigin{etag: `"v1"`, lastModified: lastMod, body: "hello"}
		url := newSemOrigin(t, o)
		hc, _, _ := semClient(newCache(t))
		doGet(t, hc, url)
		resp, body := doGet(t, hc, url)
		require.True(t, FromCache(resp))
		require.Equal(t, "hello", body)
	})
	t.Run("fresh hit", func(t *testing.T) {
		o := &semOrigin{etag: `"v1"`, body: "hello", header: map[string]string{"Cache-Control": "max-age=60"}}
		url := newSemOrigin(t, o)
		hc, _, clk := semClient(newCache(t), WithFreshness())
		doGet(t, hc, url)
		clk.advance(10 * time.Second)

		resp, _ := doGet(t, hc, url)
		hits, _ := o.stats()
		require.Equal(t, 1, hits)
		require.Equal(t, "10", resp.Header.Get("Age"))
	})
	t.Run("vary variants", func(t *testing.T) {
		url, hits := varyServer(t, "Accept-Language")

		hc, _, _ := semClient(newCache(t), WithFreshness())
		for _, lang := range []string{"en", "fr", "en", "fr"} {
			_, body := doGet(t, hc, url, "Accept-Language", lang)
			require.Equal(t, "hello-"+lang, body, "lang %s", lang)
		}

		require.Equal(t, int32(2), hits.Load(), "each variant should be fetched once")
	})
}

func diskPath(dir, key string) string {
	h := hashCacheKey(key)
	return filepath.Join(dir, h[:2], h)
}

func entrySize(t *testing.T, key string, e *CachedResponse) int64 {
	t.Helper()

	b, err := EncodeCachedResponse(key, e)
	require.NoError(t, err)

	return int64(len(b))
}

func newDisk(t *testing.T, dir string, maxBytes int64) *DiskCache {
	t.Helper()

	d, err := NewDiskCache(dir, maxBytes)
	require.NoError(t, err)

	return d
}
