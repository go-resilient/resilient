package resilient

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVaryStoresVariants(t *testing.T) {
	url, hits := varyServer(t, "Accept-Language")
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache, WithFreshness())

	steps := []struct {
		lang         string
		expectedBody string
		expectedHits int32
	}{
		{lang: "en", expectedBody: "hello-en", expectedHits: 1},
		{lang: "fr", expectedBody: "hello-fr", expectedHits: 2},
		{lang: "en", expectedBody: "hello-en", expectedHits: 2},
		{lang: "fr", expectedBody: "hello-fr", expectedHits: 2},
		{lang: "", expectedBody: "hello-", expectedHits: 3},
		{lang: "", expectedBody: "hello-", expectedHits: 3},
	}
	for i, s := range steps {
		var header []string
		if s.lang != "" {
			header = []string{"Accept-Language", s.lang}
		}

		_, body := doGet(t, hc, url, header...)
		require.Equal(t, s.expectedBody, body, "step %d: lang %q", i, s.lang)
		require.Equal(t, s.expectedHits, hits.Load(), "step %d: lang %q: origin requests", i, s.lang)
	}

	require.Equal(t, 6, entryCount(cache), "want a marker and a variant per language")
	marker, _ := mustGet(t, cache, DefaultCacheKey(getReq(t, url)))
	require.Equal(t, []string{"Accept-Language"}, marker.VaryFields)
	require.Nil(t, marker.Body)
}

func TestVaryRevalidatesVariant(t *testing.T) {
	url, hits := varyServer(t, "Accept-Language")
	hc, _, _ := semClient(NewMemoryCache(10))
	doGet(t, hc, url, "Accept-Language", "en")
	resp, body := doGet(t, hc, url, "Accept-Language", "en")
	require.Equal(t, int32(2), hits.Load())
	require.True(t, FromCache(resp), "want a 304-validated variant")
	require.Equal(t, "hello-en", body)
}

func TestVaryStarNotStored(t *testing.T) {
	url, _ := varyServer(t, "*")
	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache, WithFreshness())
	doGet(t, hc, url)
	require.Zero(t, entryCount(cache), "stored a Vary: * response")
}

func TestVaryFieldsAndVariantKey(t *testing.T) {
	fields, star := varyFields(http.Header{"Vary": {"accept-language , X-Foo", "Accept-Language"}})
	require.False(t, star)
	require.Equal(t, []string{"Accept-Language", "X-Foo"}, fields)

	_, star = varyFields(http.Header{"Vary": {"Accept, *"}})
	require.True(t, star, "* not detected")

	k1 := variantKey("k", fields, http.Header{"Accept-Language": {"en"}})
	k2 := variantKey("k", fields, http.Header{"Accept-Language": {"fr"}})
	k3 := variantKey("k", fields, http.Header{})
	k4 := variantKey("k", fields, http.Header{"Accept-Language": {""}})

	require.NotEqual(t, k1, k2)
	require.NotEqual(t, k1, k3)
	require.Equal(t, "k ", k1[:2])
	require.Equal(t, k1, variantKey("k", fields, http.Header{"Accept-Language": {"en"}}))
	assert.NotEqual(t, k3, k4, "an absent header and an empty one must select different variants")

	kList := variantKey("k", []string{"X"}, http.Header{"X": {"a", "b"}})
	kJoined := variantKey("k", []string{"X"}, http.Header{"X": {"a,b"}})
	kTrail := variantKey("k", []string{"X"}, http.Header{"X": {"a", ""}})
	kComma := variantKey("k", []string{"X"}, http.Header{"X": {"a,"}})

	assert.NotEqual(t, kList, kJoined, "distinct header values encoded to the same variant key")
	assert.NotEqual(t, kTrail, kComma, "distinct header values encoded to the same variant key")
}

func TestVariantKeyIsStable(t *testing.T) {
	got := variantKey("k", []string{"Accept-Language"}, http.Header{"Accept-Language": {"en"}})
	want := "k vary:5b1d22e6eed39fbe9288661bcb8fbae4202ac1df802dd39c9b211d5820b54570"
	require.Equal(t, want, got)
}

func TestNonVaryResponseReplacesMarker(t *testing.T) {
	var vary atomic.Bool
	vary.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if vary.Load() {
			w.Header().Set("Vary", "Accept-Language")
			w.Header().Set("ETag", `"a"`)
		} else {
			w.Header().Set("ETag", `"b"`)
		}

		_, _ = io.WriteString(w, "x")
	}))
	defer srv.Close()

	cache := NewMemoryCache(10)
	hc, _, _ := semClient(cache)
	doGet(t, hc, srv.URL, "Accept-Language", "en")
	vary.Store(false)
	doGet(t, hc, srv.URL, "Accept-Language", "en")
	req := getReq(t, srv.URL)
	req.Header.Set("Accept-Language", "en")
	entry, ok := mustGet(t, cache, DefaultCacheKey(req))
	require.True(t, ok, "primary entry missing")
	require.Empty(t, entry.VaryFields, "a non-Vary response should replace the marker")
	require.Equal(t, `"b"`, entry.ETag)
}

func TestVariantKeyReadsNonCanonicalHeaderKeys(t *testing.T) {
	fields := []string{"X-Tenant"}

	alice := variantKey("k", fields, http.Header{"x-tenant": {"alice"}})
	bob := variantKey("k", fields, http.Header{"x-tenant": {"bob"}})
	absent := variantKey("k", fields, http.Header{})

	require.NotEqual(t, alice, bob, "requests with different raw X-Tenant values share a variant")
	require.NotEqual(t, alice, absent, "a raw X-Tenant header is treated as absent")
	require.Equal(t, variantKey("k", fields, http.Header{"X-Tenant": {"alice"}}), alice,
		"the same value sent under either spelling selects different variants")
}

func varyServer(t *testing.T, vary string) (string, *atomic.Int32) {
	t.Helper()

	var hits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)

		lang := r.Header.Get("Accept-Language")
		etag := `"` + lang + `"`

		if vary != "" {
			w.Header().Set("Vary", vary)
		}

		w.Header().Set("Cache-Control", "max-age=60")
		w.Header().Set("ETag", etag)

		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		_, _ = io.WriteString(w, "hello-"+lang)
	}))
	t.Cleanup(srv.Close)

	return srv.URL, &hits
}
