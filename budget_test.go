package resilient

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetryBudgetRatio(t *testing.T) {
	b, _ := newTestBudget(0.2, 0, 10*time.Second)
	requests(b, 10)

	for i, want := range []bool{true, true, false, false} {
		require.Equalf(t, want, b.TryRetry(), "retry %d (20%% of 10 requests)", i)
	}
}

func TestRetryBudgetMinPerSecond(t *testing.T) {
	b, _ := newTestBudget(0, 1, 10*time.Second)
	for i := range 10 {
		require.Truef(t, b.TryRetry(), "retry %d denied; the 1/s floor over 10s allows 10", i)
	}

	require.False(t, b.TryRetry(), "11th retry allowed")
}

func TestRetryBudgetDeniedRetriesAreNotCounted(t *testing.T) {
	b, _ := newTestBudget(0.2, 0, 10*time.Second)
	requests(b, 5)
	require.True(t, b.TryRetry(), "first retry denied")

	for range 5 {
		b.TryRetry()
	}

	requests(b, 5)
	require.True(t, b.TryRetry(), "retry denied after 10 requests and 1 retry; denied attempts were counted")
}

func TestRetryBudgetWindowExpires(t *testing.T) {
	b, clk := newTestBudget(0.5, 0, 10*time.Second)
	requests(b, 2)
	require.True(t, b.TryRetry(), "want exactly one retry from 2 requests at 50%")
	require.False(t, b.TryRetry(), "want exactly one retry from 2 requests at 50%")
	clk.advance(11 * time.Second)
	require.False(t, b.TryRetry(), "retry allowed after the window emptied")
	requests(b, 2)
	require.True(t, b.TryRetry(), "old retries still counted after the window passed")
}

func TestRetryBudgetSlidesPerBucket(t *testing.T) {
	b, clk := newTestBudget(1, 0, 10*time.Second)
	requests(b, 1)
	clk.advance(6 * time.Second)
	requests(b, 1)
	clk.advance(5 * time.Second)
	require.True(t, b.TryRetry(), "want exactly one retry from the one request still in the window")
	require.False(t, b.TryRetry(), "want exactly one retry from the one request still in the window")
}

func TestNewRetryBudgetSanitizesArguments(t *testing.T) {
	b := NewRetryBudget(-1, -1, 0)
	require.Equal(t, 0.0, b.ratio)
	require.Equal(t, 0.0, b.minPerSecond)
	require.Equal(t, 10*time.Second, b.window)
	requests(b, 100)
	require.False(t, b.TryRetry(), "zero budget allowed a retry")
}

func TestDefaultRetryBudget(t *testing.T) {
	b := DefaultRetryBudget()
	require.Equal(t, 0.2, b.ratio)
	require.Equal(t, 10.0, b.minPerSecond)
	require.Equal(t, 10*time.Second, b.window)
}

func TestRetryBudgetConcurrent(t *testing.T) {
	b := NewRetryBudget(0.5, 0, time.Minute)

	var (
		wg sync.WaitGroup
		mu sync.Mutex
	)

	allowed := 0

	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for range 100 {
				b.Request()

				if b.TryRetry() {
					mu.Lock()
					allowed++
					mu.Unlock()
				}
			}
		}()
	}

	wg.Wait()
	require.LessOrEqual(t, allowed, 400, "retries allowed for 800 requests at 50%")
}

var _ RetryBudget = (*WindowRetryBudget)(nil)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.t = c.t.Add(d)
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.t
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

//nolint:unparam // The window is a parameter so tests read as configuration.
func newTestBudget(ratio, minPerSecond float64, window time.Duration) (*WindowRetryBudget, *fakeClock) {
	clk := newFakeClock()
	b := NewRetryBudget(ratio, minPerSecond, window)
	b.now = clk.now

	return b, clk
}

func requests(b RetryBudget, n int) {
	for range n {
		b.Request()
	}
}
