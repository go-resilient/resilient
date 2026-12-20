package resilient

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheOversizeReplacementRemovesEntry(t *testing.T) {
	for name, chunked := range map[string]bool{"known length": false, "chunked": true} {
		t.Run(name, func(t *testing.T) {
			var version atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(HeaderCacheControl, "max-age=1000")

				body := "small"
				if version.Load() > 0 {
					body = strings.Repeat("x", 100)
				}

				if chunked {
					w.(http.Flusher).Flush()
				}

				_, _ = w.Write([]byte(body))
			}))
			t.Cleanup(srv.Close)

			hc := cachingHTTPClient(NewMemoryCache(10), WithMaxBodySize(10), WithFreshness())

			_, body := doGet(t, hc, srv.URL)
			require.Equal(t, "small", body)

			resp, body := doGet(t, hc, srv.URL)
			require.True(t, FromCache(resp), "the first response is stored")
			require.Equal(t, "small", body)

			version.Store(1)

			_, body = doGet(t, hc, srv.URL, HeaderCacheControl, "no-cache")
			require.Len(t, body, 100, "the forced revalidation's answer")

			resp, body = doGet(t, hc, srv.URL)
			assert.Len(t, body, 100, "served the replaced entry (FromCache %v)", FromCache(resp))
		})
	}
}
