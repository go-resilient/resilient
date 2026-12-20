package resilientotel

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-resilient/resilient"
)

func TestErrorTextsRedactURLs(t *testing.T) {
	hang := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	t.Cleanup(hang.Close)

	hop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://127.0.0.1:1/cb?code=OAUTHCODE&token=HOPSECRET", http.StatusFound)
	}))
	t.Cleanup(hop.Close)

	withUser := func(u string) string { return strings.Replace(u, "http://", "http://alice:PASSWORD@", 1) }

	cases := map[string]struct {
		url  string
		opts []resilient.Option
		ctx  time.Duration
	}{
		"dial refused":      {url: "http://alice:PASSWORD@127.0.0.1:1/x?token=SECRET&sig=SIGSECRET"},
		"attempt timeout":   {url: withUser(hang.URL) + "/x?access_token=SECRET", opts: []resilient.Option{resilient.WithAttemptTimeout(50 * time.Millisecond)}},
		"context deadline":  {url: withUser(hang.URL) + "/x?token=SECRET", ctx: 50 * time.Millisecond},
		"redirect hop":      {url: hop.URL + "/start"},
		"nested RetryError": {url: "http://alice:PASSWORD@127.0.0.1:1/x?token=SECRET", opts: []resilient.Option{resilient.WithHTTPClient(resilient.New(resilient.WithRetryMax(0)).StandardClient())}},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)

			ctx := context.Background()
			if tc.ctx > 0 {
				var cancel context.CancelFunc

				ctx, cancel = context.WithTimeout(ctx, tc.ctx)
				defer cancel()
			}

			_, err := h.client(append([]resilient.Option{resilient.WithRetryMax(0)}, tc.opts...)...).GetWithContext(ctx, tc.url)
			require.Error(t, err)

			texts, types := errorTexts(t, h)
			for _, text := range texts {
				for _, secret := range []string{"alice", "PASSWORD", "SECRET", "OAUTHCODE"} {
					assert.NotContains(t, text, secret)
				}

				assert.Contains(t, text, "127.0.0.1", "the host stays, for diagnosis")
			}

			assert.Equal(t, []string{"*url.Error"}, types, "the exception keeps the error's type")
		})
	}
}

func TestRedactErrorText(t *testing.T) {
	cases := map[string]string{
		`Get "http://alice:***@h:1/x?token=s&flag": refused`: `Get "http://REDACTED@h:1/x?token=REDACTED&flag": refused`,
		`GET http://h/x?a=1#frag giving up`:                  `GET http://h/x?a=REDACTED giving up`,
		`no URL here`:                                        `no URL here`,
		`two: "https://h/a?k=v" and 'http://u@h2/b'`:         `two: "https://h/a?k=REDACTED" and 'http://REDACTED@h2/b'`,
		`not a URL: foo://`:                                  `not a URL: foo://`,
	}

	for in, want := range cases {
		assert.Equal(t, want, redactErrorText(in), in)
	}
}

func errorTexts(t *testing.T, h *harness) (texts, types []string) {
	t.Helper()

	spans := h.clientSpans()
	require.NotEmpty(t, spans)

	s := spans[len(spans)-1]
	texts = append(texts, s.Status().Description)

	for _, e := range s.Events() {
		for _, a := range e.Attributes {
			switch a.Key {
			case "exception.message":
				texts = append(texts, a.Value.AsString())
			case "exception.type":
				types = append(types, a.Value.AsString())
			}
		}
	}

	require.Len(t, texts, 2, "a status description and one exception message")

	return texts, types
}
