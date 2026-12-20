package resilient

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewBoundsSilentServer(t *testing.T) {
	testCases := []struct {
		name  string
		opts  []Option
		err   error
		want  time.Duration
		slack time.Duration
	}{
		{"each attempt", []Option{WithRetryMax(0)}, ErrAttemptTimeout, 30 * time.Second, 0},
		{"whole exchange", []Option{WithAttemptTimeout(0), WithRetryMax(0)}, context.DeadlineExceeded, 5 * time.Minute, 0},
		{"retries", []Option{WithRetryMax(1000)}, context.DeadlineExceeded, 5 * time.Minute, DefaultAttemptTimeout + defaultRetryWaitMax},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				_, err := New(append([]Option{WithHTTPClient(silentServer())}, tc.opts...)...).Get("http://a.test/")
				require.ErrorIs(t, err, tc.err)

				elapsed := time.Since(start)
				assert.LessOrEqual(t, elapsed, tc.want)
				assert.GreaterOrEqual(t, elapsed, tc.want-tc.slack)
			})
		})
	}
}

func TestNewDeadlineCoversStalledBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hc := &http.Client{Transport: RoundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Status: "200 OK", Header: http.Header{}, Request: r, ContentLength: -1,
				Body: io.NopCloser(stalledReader(func(p []byte) (int, error) {
					<-r.Context().Done()
					return 0, r.Context().Err()
				}))}, nil
		})}
		start := time.Now()
		resp, err := New(WithHTTPClient(hc)).Get("http://a.test/")
		require.NoError(t, err)

		defer resp.Body.Close()

		_, err = io.ReadAll(resp.Body)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 5*time.Minute, time.Since(start))
	})
}

func TestTimeoutDefaultsCanBeTurnedOff(t *testing.T) {
	testCases := []struct {
		name string
		c    func(hc *http.Client) *Client
	}{
		{"options", func(hc *http.Client) *Client {
			return New(WithHTTPClient(hc), WithTimeout(0), WithAttemptTimeout(0), WithRetryMax(0))
		}},
		{"zero value", func(hc *http.Client) *Client { return &Client{HTTPClient: hc} }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(24*time.Hour, cancel)

				req, err := NewRequestWithContext(ctx, http.MethodGet, "http://a.test/", nil)
				require.NoError(t, err)

				start := time.Now()
				_, err = tc.c(silentServer()).DoRequest(req)
				require.ErrorIs(t, err, context.Canceled)
				assert.Equal(t, 24*time.Hour, time.Since(start), "only the caller's cancellation should end it")
			})
		})
	}
}

func TestNewStopsGzipBombAtDefaultLimit(t *testing.T) {
	srv := gzipBomb(t, 101<<20)
	resp, err := New().Get(srv.URL)
	require.NoError(t, err)

	defer resp.Body.Close()

	n, err := io.Copy(io.Discard, resp.Body)
	require.ErrorIs(t, err, ErrBodyTooLarge)
	assert.Equal(t, int64(100<<20), n)
}

func TestNewRejectsOversizedContentLength(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "104857601")
	}))
	t.Cleanup(srv.Close)
	_, err := New(WithRetryMax(0)).Get(srv.URL)
	require.ErrorIs(t, err, ErrBodyTooLarge)
}

func TestDoJSONStopsGzipBombAtLimit(t *testing.T) {
	srv := gzipBomb(t, 2<<20)

	var out string

	_, err := New(WithMaxResponseBodySize(1<<20)).JSON(context.Background(), http.MethodGet, srv.URL, nil, &out)
	require.ErrorIs(t, err, ErrBodyTooLarge)
}

func TestBodyLimitDefaultCanBeTurnedOff(t *testing.T) {
	srv := gzipBomb(t, 101<<20)

	testCases := []struct {
		name string
		c    *Client
	}{
		{"option", New(WithMaxResponseBodySize(0))},
		{"zero value", &Client{}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := tc.c.Get(srv.URL)
			require.NoError(t, err)

			defer resp.Body.Close()

			n, err := io.Copy(io.Discard, resp.Body)
			require.NoError(t, err)
			assert.Equal(t, int64(101<<20), n)
		})
	}
}

func TestUpgradedConnectionOutlivesLimits(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
		rw.Flush()

		for {
			line, err := rw.ReadString('\n')
			if err != nil {
				return
			}

			_, _ = rw.WriteString(line)
			rw.Flush()
		}
	}))
	t.Cleanup(srv.Close)

	testCases := []struct {
		name string
		c    *Client
		wait time.Duration
	}{
		{"defaults", New(), 0},
		{"small body limit", New(WithMaxResponseBodySize(1)), 0},
		{"past Timeout", New(WithTimeout(100 * time.Millisecond)), 300 * time.Millisecond},
		{"past AttemptTimeout", New(WithTimeout(0), WithAttemptTimeout(100*time.Millisecond)), 300 * time.Millisecond},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := NewRequest(http.MethodGet, srv.URL, nil)
			require.NoError(t, err)
			req.Header.Set("Connection", "Upgrade")
			req.Header.Set("Upgrade", "echo")
			resp, err := tc.c.DoRequest(req)
			require.NoError(t, err)

			defer resp.Body.Close()

			require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
			conn, ok := resp.Body.(io.ReadWriter)
			require.True(t, ok, "an upgraded body must be writable")
			time.Sleep(tc.wait)

			_, err = conn.Write([]byte("ping pong\n"))
			require.NoError(t, err)
			line, err := bufio.NewReader(conn).ReadString('\n')
			require.NoError(t, err)
			assert.Equal(t, "ping pong\n", line)
		})
	}
}

type stalledReader func([]byte) (int, error)

func (f stalledReader) Read(p []byte) (int, error) { return f(p) }

func gzipBomb(t *testing.T, n int) *httptest.Server {
	t.Helper()

	var wire bytes.Buffer

	z := gzip.NewWriter(&wire)
	_, err := z.Write([]byte{'"'})
	require.NoError(t, err)

	chunk := bytes.Repeat([]byte{'a'}, 1<<20)
	for left := n - 1; left > 0; left -= min(left, len(chunk)) {
		_, err = z.Write(chunk[:min(left, len(chunk))])
		require.NoError(t, err)
	}

	require.NoError(t, z.Close())

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(wire.Bytes())
	}))
	t.Cleanup(srv.Close)

	return srv
}

func silentServer() *http.Client {
	return &http.Client{Transport: RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
}
