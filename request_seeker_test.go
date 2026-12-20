package resilient

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequestSeekableBodySentFromCurrentOffset(t *testing.T) {
	var got []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got = append(got, string(b))

		if len(got) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(srv.Close)

	for name, wrap := range map[string]func(*strings.Reader) io.ReadSeeker{
		"ReaderAt":        func(r *strings.Reader) io.ReadSeeker { return r },
		"ReadSeeker only": func(r *strings.Reader) io.ReadSeeker { return readSeekerOnly{r} },
	} {
		t.Run(name, func(t *testing.T) {
			got = nil
			r := strings.NewReader("skip:payload")
			_, err := io.ReadFull(r, make([]byte, 5))
			require.NoError(t, err)

			req, err := NewRequest(http.MethodPut, srv.URL, wrap(r))
			require.NoError(t, err)
			assert.Equal(t, int64(7), req.ContentLength)

			if name == "ReaderAt" {
				pos, _ := r.Seek(0, io.SeekCurrent)
				assert.Equal(t, int64(5), pos, "the caller's reader moved")
			}

			resp, err := fastClient().DoRequest(req)
			require.NoError(t, err)
			resp.Body.Close()
			assert.Equal(t, []string{"payload", "payload"}, got)
		})
	}
}

type readSeekerOnly struct{ io.ReadSeeker }
