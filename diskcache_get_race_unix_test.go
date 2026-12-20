//go:build unix

package resilient

import (
	"context"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiskCacheGetDoesNotReindexRemovedEntry(t *testing.T) {
	testCases := []struct {
		name    string
		remove  func(t *testing.T, d *DiskCache)
		wantLen int
	}{
		{
			name: "delete",
			remove: func(t *testing.T, d *DiskCache) {
				t.Helper()
				require.NoError(t, d.Delete(context.Background(), "a"))
			},
			wantLen: 0,
		},
		{
			name: "eviction",
			remove: func(t *testing.T, d *DiskCache) {
				t.Helper()
				require.NoError(t, d.Set(context.Background(), "b", &CachedResponse{StatusCode: 200, Body: []byte("bbbb")}))
			},
			wantLen: 1,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			entry := &CachedResponse{StatusCode: 200, Body: []byte("aaaa")}

			data, err := EncodeCachedResponse("a", entry)
			require.NoError(t, err)

			d, err := NewDiskCache(t.TempDir(), int64(len(data))+8)
			require.NoError(t, err)
			require.NoError(t, d.Set(context.Background(), "a", entry))

			path := d.path(hashCacheKey("a"))
			require.NoError(t, os.Remove(path))
			require.NoError(t, syscall.Mkfifo(path, 0o600))

			got := make(chan bool)

			go func() {
				_, ok, _ := d.Get(context.Background(), "a")
				got <- ok
			}()

			pipe, err := os.OpenFile(path, os.O_WRONLY, 0)
			require.NoError(t, err)

			tc.remove(t, d)

			_, err = pipe.Write(data)
			require.NoError(t, err)
			require.NoError(t, pipe.Close())
			<-got

			_, err = os.Stat(path)
			require.ErrorIs(t, err, os.ErrNotExist, "a's file")
			require.Equal(t, tc.wantLen, d.Len(), "indexed entries")

			d.mu.Lock()
			defer d.mu.Unlock()

			_, indexed := d.items[hashCacheKey("a")]
			require.False(t, indexed, "a is indexed with no file")
			require.LessOrEqual(t, d.bytes, d.maxBytes, "indexed bytes")
		})
	}
}
