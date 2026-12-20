package resilient

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNonIdempotentRetriedWhenNeverConnected(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	var log attemptLog

	c := New(WithRetryMax(3), WithRetryWait(time.Millisecond, time.Millisecond), WithAttemptHook(log.hook))

	_, err = c.Post("http://"+addr+"/x", "text/plain", strings.NewReader("payload"))
	require.Error(t, err)

	infos := log.all()
	require.Len(t, infos, 4, "attempts")

	for _, info := range infos {
		assert.False(t, info.Sent, "attempt %d reported as sent", info.Attempt)
	}
}

func TestNonIdempotentNotRetriedAfterConnecting(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	t.Cleanup(srv.Close)

	var log attemptLog

	c := New(WithRetryMax(3), WithRetryWait(time.Millisecond, time.Millisecond), WithAttemptHook(log.hook))

	_, err := c.Post(srv.URL, "text/plain", strings.NewReader("payload"))
	require.Error(t, err)

	infos := log.all()
	require.Len(t, infos, 1, "attempts")
	assert.True(t, infos[0].Sent, "the attempt reached the server")
}

type attemptLog struct {
	mu    sync.Mutex
	infos []AttemptInfo
}

func (l *attemptLog) hook(_ context.Context, info AttemptInfo) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.infos = append(l.infos, info)
}

func (l *attemptLog) all() []AttemptInfo {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]AttemptInfo(nil), l.infos...)
}
