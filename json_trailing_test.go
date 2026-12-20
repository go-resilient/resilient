package resilient

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDoJSONRejectsTrailingData(t *testing.T) {
	cases := map[string]struct {
		body string
		ok   bool
	}{
		"trailing newline": {`{"a":1}` + "\n", true},
		"trailing garbage": {`{"a":1}garbage`, false},
		"second value":     {`{"a":1}{"a":2}`, false},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var hits int

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits++

				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(srv.Close)

			req, err := NewRequest(http.MethodGet, srv.URL, nil)
			require.NoError(t, err)

			var out struct{ A int }

			_, err = fastClient().DoJSON(req, &out)
			if tc.ok {
				require.NoError(t, err)
				assert.Equal(t, 1, out.A)

				return
			}

			require.ErrorContains(t, err, "client: decoding response:")
			assert.Equal(t, 1, hits, "a decoding error is not retried")
		})
	}
}
