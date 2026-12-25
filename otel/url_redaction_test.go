package resilientotel

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-resilient/resilient"
)

func TestRedactURLSemconvKeys(t *testing.T) {
	u, err := url.Parse("https://bucket.s3.amazonaws.com/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256" +
		"&X-Amz-Credential=AKIA%2F20260101&X-Amz-Security-Token=STS&X-Amz-Signature=SIGV4" +
		"&AWSAccessKeyId=AKIA&Signature=S&sig=s&X-Goog-Signature=G&signature=lower&page=2")
	require.NoError(t, err)

	assert.Equal(t, "https://bucket.s3.amazonaws.com/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256"+
		"&X-Amz-Credential=REDACTED&X-Amz-Security-Token=REDACTED&X-Amz-Signature=REDACTED"+
		"&AWSAccessKeyId=REDACTED&Signature=REDACTED&sig=REDACTED&X-Goog-Signature=REDACTED&signature=lower&page=2",
		redactURL(u))
}

func TestWithURLRedactor(t *testing.T) {
	h := newHarness(t)
	noQuery := WithURLRedactor(func(u *url.URL) *url.URL {
		if u.Path == "/hidden" {
			return nil
		}

		u.RawQuery = ""

		return u
	})
	client := resilient.New(resilient.WithRetryMax(0), Instrument(WithTracerProvider(h.tp), WithMeterProvider(h.mp), noQuery))

	req, err := http.NewRequest(http.MethodGet, "http://127.0.0.1:1/x?own=SECRET", nil)
	require.NoError(t, err)

	_, err = client.Do(req)
	require.Error(t, err)
	assert.Equal(t, "own=SECRET", req.URL.RawQuery, "the request was changed")

	_, err = client.Get("http://127.0.0.1:1/hidden")
	require.Error(t, err)

	spans := h.spans.Ended()
	require.Len(t, spans, 2)

	for i, want := range []string{"http://127.0.0.1:1/x", "REDACTED"} {
		var got string

		for _, a := range spans[i].Attributes() {
			if a.Key == "url.full" {
				got = a.Value.AsString()
			}
		}

		assert.Equal(t, want, got)
		assert.NotContains(t, spans[i].Status().Description, "own")
		assert.NotContains(t, spans[i].Status().Description, "hidden")
	}
}
