package resilient

import (
	"sync"
	"time"
)

// WindowRetryBudget allows, over a sliding window, retries up to ratio times the number of first attempts plus
// minPerSecond × window, so clients with little traffic can still retry.
//
// The zero value is ready to use, with DefaultRetryBudget's settings.
type WindowRetryBudget struct {
	mu sync.Mutex
	// set by NewRetryBudget; false means DefaultRetryBudget's settings.
	configured bool

	ratio        float64
	minPerSecond float64
	window       time.Duration
	buckets      [budgetBuckets]budgetBucket
	now          func() time.Time
}

// NewRetryBudget returns a WindowRetryBudget. Negative ratio or minPerSecond are treated as 0; a window <= 0 means 10s.
func NewRetryBudget(ratio, minPerSecond float64, window time.Duration) *WindowRetryBudget {
	if window <= 0 {
		window = 10 * time.Second
	}

	return &WindowRetryBudget{
		configured:   true,
		ratio:        max(ratio, 0),
		minPerSecond: max(minPerSecond, 0),
		window:       window,
		now:          time.Now,
	}
}

// DefaultRetryBudget allows retries of up to 20% of requests plus 10 per second over a 10s window (Finagle's defaults).
func DefaultRetryBudget() *WindowRetryBudget {
	return NewRetryBudget(0.2, 10, 10*time.Second) // keep in step with settings.
}

// Request implements [RetryBudget], recording a first attempt in the current window.
func (b *WindowRetryBudget) Request() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.current().requests++
}

// TryRetry implements [RetryBudget], reporting whether the window's retry budget allows a retry and consuming it if so.
func (b *WindowRetryBudget) TryRetry() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	cur := b.current()
	now := b.timeNow()
	ratio, minPerSecond, window := b.settings()

	var requests, retries int64

	for i := range b.buckets {
		if bk := &b.buckets[i]; !bk.start.IsZero() && now.Sub(bk.start) < window {
			requests += bk.requests
			retries += bk.retries
		}
	}

	allowed := ratio*float64(requests) + minPerSecond*window.Seconds()
	if float64(retries+1) > allowed {
		return false
	}

	cur.retries++

	return true
}

// settings returns the budget's ratio, minPerSecond and window: DefaultRetryBudget's in a zero WindowRetryBudget.
func (b *WindowRetryBudget) settings() (ratio, minPerSecond float64, window time.Duration) {
	if !b.configured {
		return 0.2, 10, 10 * time.Second
	}

	return b.ratio, b.minPerSecond, b.window
}

func (b *WindowRetryBudget) timeNow() time.Time {
	if b.now == nil {
		return time.Now()
	}

	return b.now()
}

func (b *WindowRetryBudget) current() *budgetBucket {
	_, _, window := b.settings()
	width := max(window/budgetBuckets, 1)
	slot := b.timeNow().Truncate(width)

	bk := &b.buckets[(slot.UnixNano()/int64(width))%budgetBuckets]
	if !bk.start.Equal(slot) {
		*bk = budgetBucket{start: slot}
	}

	return bk
}
