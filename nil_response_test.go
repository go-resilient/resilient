package resilient

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheTransportNilResponseIsAnError(t *testing.T) {
	nilNil := roundTripperFunc(func(*http.Request) (*http.Response, error) { return nil, nil })

	for name, opts := range map[string][]CacheOption{
		"plain":      nil,
		"coalescing": {WithCoalescing()},
	} {
		t.Run(name, func(t *testing.T) {
			for _, method := range []string{http.MethodGet, http.MethodDelete} {
				hc := &http.Client{Transport: NewCacheTransport(nilNil, NewMemoryCache(10), opts...)}

				req, err := http.NewRequest(method, "http://a.test/x", nil)
				require.NoError(t, err)

				var resp *http.Response

				require.NotPanics(t, func() { resp, err = hc.Do(req) }, method)
				require.ErrorIs(t, err, ErrNilResponse, method)
				assert.Nil(t, resp)
			}

			c := New(WithHTTPClient(&http.Client{Transport: nilNil}), WithETagCache(NewMemoryCache(10), opts...),
				WithRetryMax(0), WithRetryWait(time.Millisecond, time.Millisecond))

			_, err := c.Get("http://a.test/y")
			require.ErrorContains(t, err, "nil *http.Response with a nil error", "through Client")
		})
	}
}
