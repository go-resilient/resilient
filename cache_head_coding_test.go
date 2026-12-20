package resilient

import (
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheHeadForDecodedEntryAsksForGzip(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		changed, noConditional bool
	}{
		{name: "unchanged, 304"},
		{name: "unchanged, 200", noConditional: true},
		{name: "changed", changed: true},
		{name: "changed, unconditional", changed: true, noConditional: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := tc.changed
			o := &codingOrigin{noConditional: tc.noConditional}
			u := newFeatOrigin(t, o) + "/x"
			cache := NewMemoryCache(10)
			hc, _, clk := semClient(cache, WithFreshness())
			resp, body := send(t, hc, http.MethodGet, u)
			require.True(t, resp.Uncompressed, "Go's transport decoded the GET")
			require.Equal(t, "hello hello hello v0", body)
			clk.advance(5 * time.Second)

			if changed {
				o.bump()
			}

			resp, _ = send(t, hc, http.MethodHead, u)
			assert.Equal(t, []string{encodingGzip}, o.headEncodings(), "the HEAD asks for the GET's coding")
			assert.Empty(t, resp.Header.Get(HeaderContentEncoding), "the caller asked no coding")
			assert.True(t, resp.Uncompressed)

			if cl := resp.Header.Get(HeaderContentLength); cl != "" {
				assert.Equal(t, strconv.Itoa(len("hello hello hello v0")), cl, "never the gzip representation's length")
			}

			req := getReq(t, u)
			stored, ok := mustGet(t, cache, variantKey(DefaultCacheKey(req), []string{HeaderAcceptEncoding}, req.Header))
			require.True(t, ok)

			if changed {
				assert.True(t, stored.MarkedStale, "a changed resource must not be hidden by the content coding")
				assert.Equal(t, `"v0-gzip"`, stored.ETag)
				_, body = send(t, hc, http.MethodGet, u)
				assert.Equal(t, "hello hello hello v1", body)

				return
			}

			assert.False(t, stored.MarkedStale)
			assert.True(t, FromCache(resp), "a HEAD that freshened the entry is answered from it")
			assert.Equal(t, `"v0-gzip"`, resp.Header.Get(HeaderETag))
			resp, body = send(t, hc, http.MethodGet, u)
			assert.True(t, FromCache(resp), "freshened by the HEAD")
			assert.Equal(t, "hello hello hello v0", body)
		})
	}
}

func TestCacheHeadOtherCodingLeavesEntryAlone(t *testing.T) {
	o := &codingOrigin{identityHead: true}
	u := newFeatOrigin(t, o) + "/x"
	cache := NewMemoryCache(10)
	hc, _, clk := semClient(cache, WithFreshness())
	send(t, hc, http.MethodGet, u)
	clk.advance(5 * time.Second)
	send(t, hc, http.MethodHead, u)
	req := getReq(t, u)
	stored, ok := mustGet(t, cache, variantKey(DefaultCacheKey(req), []string{HeaderAcceptEncoding}, req.Header))
	require.True(t, ok)
	assert.False(t, stored.MarkedStale)
}

func TestCacheHeadAddedEncodingNotAChangeBelow(t *testing.T) {
	o := &codingOrigin{}
	u := newFeatOrigin(t, o) + "/x"
	next := RoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return http.DefaultTransport.RoundTrip(req.Clone(req.Context()))
	})
	rt := NewCacheTransport(next, NewMemoryCache(10)).(*cacheTransport)
	hc := &http.Client{Transport: rt}
	send(t, hc, http.MethodGet, u)
	send(t, hc, http.MethodHead, u)
	assert.False(t, rt.bypass.Load(), "the cache's own Accept-Encoding must not count as a change below it")
	assert.Equal(t, []string{encodingGzip}, o.headEncodings())
}

func TestCacheHeadForCodedEntryComparesETag(t *testing.T) {
	o := &codingOrigin{}
	u := newFeatOrigin(t, o) + "/x"
	cache := NewMemoryCache(10)
	hc, _, clk := semClient(cache, WithFreshness())
	resp, _ := send(t, hc, http.MethodGet, u, HeaderAcceptEncoding, encodingGzip)
	require.False(t, resp.Uncompressed)
	require.Equal(t, encodingGzip, resp.Header.Get(HeaderContentEncoding))
	clk.advance(5 * time.Second)
	o.bump()
	send(t, hc, http.MethodHead, u, HeaderAcceptEncoding, encodingGzip)

	req := getReq(t, u)
	req.Header.Set(HeaderAcceptEncoding, encodingGzip)
	stored, ok := mustGet(t, cache, variantKey(DefaultCacheKey(req), []string{HeaderAcceptEncoding}, req.Header))
	require.True(t, ok)
	assert.True(t, stored.MarkedStale, "a changed resource must not be hidden by the content coding")
}

type codingOrigin struct {
	mu            sync.Mutex
	version       int
	identityHead  bool
	noConditional bool
	headAE        []string
}

func (o *codingOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()

	version, identityHead, noConditional := o.version, o.identityHead, o.noConditional
	if r.Method == http.MethodHead {
		o.headAE = append(o.headAE, r.Header.Get(HeaderAcceptEncoding))
	}
	o.mu.Unlock()

	gz := r.Header.Get(HeaderAcceptEncoding) == encodingGzip && (!identityHead || r.Method != http.MethodHead)

	etag := fmt.Sprintf(`"v%d"`, version)
	if gz {
		etag = fmt.Sprintf(`"v%d-gzip"`, version)
	}

	w.Header().Set(HeaderCacheControl, "max-age=1")
	w.Header().Set(HeaderETag, etag)
	w.Header().Set(HeaderVary, HeaderAcceptEncoding)

	if r.Header.Get(HeaderIfNoneMatch) == etag && !noConditional {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	body := fmt.Sprintf("hello hello hello v%d", version)

	if gz {
		w.Header().Set(HeaderContentEncoding, encodingGzip)
		zw := gzip.NewWriter(w)
		_, _ = io.WriteString(zw, body)
		zw.Close()

		return
	}

	w.Header().Set(HeaderContentLength, strconv.Itoa(len(body)))

	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, body)
	}
}

func (o *codingOrigin) bump() {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.version++
}

func (o *codingOrigin) headEncodings() []string {
	o.mu.Lock()
	defer o.mu.Unlock()

	return append([]string(nil), o.headAE...)
}
