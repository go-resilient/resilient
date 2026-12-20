package resilient

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCoalescedResponseStoredOnce(t *testing.T) {
	cache, _ := coalescedStore(t, 10)
	require.EqualValues(t, 1, cache.sets.Load(), "entry writes")
}

// The response to a coalesced request is stored with the time its request was sent for, the first caller's, not that
// of a caller that joined later: a later time would understate the entry's age (RFC 9111 §4.2.3).
func TestCoalescedResponseStoredWithSharedRequestTime(t *testing.T) {
	cache, leaderAt := coalescedStore(t, 10)

	req, err := http.NewRequest(http.MethodGet, "http://example.com/x", nil)
	require.NoError(t, err)

	entry, ok := mustGet(t, cache, DefaultCacheKey(req))
	require.True(t, ok, "stored")
	require.True(t, entry.RequestTime.Equal(leaderAt), "RequestTime %v, want the first caller's %v", entry.RequestTime, leaderAt)
}

func coalescedStore(t *testing.T, n int) (cache *countingCache, leaderAt time.Time) {
	t.Helper()

	release := make(chan struct{})
	next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		<-release

		h := http.Header{}
		h.Set(HeaderCacheControl, "max-age=600")

		return &http.Response{
			StatusCode: http.StatusOK, Header: h, Body: io.NopCloser(strings.NewReader("shared")), ContentLength: 6,
			Request: req,
		}, nil
	})

	clk := newFakeClock()
	cache = &countingCache{Cache: NewMemoryCache(10)}
	ct := NewCacheTransport(next, cache, WithFreshness(), WithCoalescing()).(*cacheTransport)
	ct.now = clk.now
	hc := &http.Client{Transport: ct}

	var wg sync.WaitGroup

	get := func() {
		wg.Go(func() {
			resp, err := hc.Get("http://example.com/x")
			if err != nil {
				t.Error(err)
				return
			}

			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			if string(b) != "shared" {
				t.Errorf("body %q", b)
			}
		})
	}

	leaderAt = clk.now()

	get()
	waitParticipants(t, ct.next.(*coalescer), 1)
	clk.advance(time.Second)

	for range n - 1 {
		get()
	}

	waitParticipants(t, ct.next.(*coalescer), n)
	close(release)
	wg.Wait()

	return cache, leaderAt
}
