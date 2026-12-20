package resilient

import (
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"
)

// ExponentialBackoff waits min * 2^attemptNum, capped at max. On a 429 or 503 with Retry-After it waits at least that
// long (not capped by max): Retry-After is a lower bound, so a Retry-After of 0 doesn't make retries back to back.
func ExponentialBackoff(min, max time.Duration, attemptNum int, resp *http.Response) time.Duration {
	min, max = waitBounds(min, max)

	return atLeastRetryAfter(resp, exponential(min, max, attemptNum))
}

// waitBounds returns min and max made usable: a negative min counts as 0, and a max below min as min.
func waitBounds(min, max time.Duration) (time.Duration, time.Duration) {
	if min < 0 {
		min = 0
	}

	if max < min {
		max = min
	}

	return min, max
}

// exponential returns min * 2^attemptNum, capped at max; min and max are as waitBounds returns them.
func exponential(min, max time.Duration, attemptNum int) time.Duration {
	wait := math.Pow(2, float64(attemptNum)) * float64(min)
	// >=, not >: float64(math.MaxInt64) is 2^63, which time.Duration can't hold.
	if wait >= float64(max) || math.IsInf(wait, 0) || math.IsNaN(wait) {
		return max
	}

	return time.Duration(wait)
}

// DefaultBackoff waits a random duration in [min, min * 2^(attemptNum+1)], capped at max, so clients that failed
// together do not retry in lockstep. On a 429 or 503 with Retry-After it waits at least that long, as
// ExponentialBackoff does.
func DefaultBackoff(min, max time.Duration, attemptNum int, resp *http.Response) time.Duration {
	min, max = waitBounds(min, max)

	upper := exponential(min, max, attemptNum+1)
	if upper <= min {
		return atLeastRetryAfter(resp, upper)
	}

	span := int64(upper - min) // both are in [0, MaxInt64], so this can't overflow; span+1 can.
	if span < math.MaxInt64 {
		span++
	}

	//nolint:gosec // The value is retry jitter, not a secret.
	return atLeastRetryAfter(resp, min+time.Duration(rand.Int64N(span)))
}

// LinearJitterBackoff waits a random duration in [min, max) multiplied by attemptNum+1, at most [math.MaxInt64]. On a
// 429 or 503 with Retry-After it waits at least that long, as ExponentialBackoff does.
func LinearJitterBackoff(min, max time.Duration, attemptNum int, resp *http.Response) time.Duration {
	min, max = waitBounds(min, max)

	multiplier := int64(attemptNum) + 1
	if multiplier < 1 {
		multiplier = 1
	}

	wait := min
	if max > min {
		//nolint:gosec // The value is retry jitter, not a secret.
		wait += time.Duration(rand.Int64N(int64(max - min)))
	}

	return atLeastRetryAfter(resp, time.Duration(mulSat(int64(wait), multiplier)))
}

// atLeastRetryAfter returns wait, or resp's Retry-After (on a 429 or 503) when that is longer.
func atLeastRetryAfter(resp *http.Response, wait time.Duration) time.Duration {
	if d, ok := retryAfter(resp); ok && d > wait {
		return d
	}

	return wait
}

func retryAfter(resp *http.Response) (time.Duration, bool) {
	if resp == nil || (resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusServiceUnavailable) {
		return 0, false
	}

	v := resp.Header.Get(HeaderRetryAfter)
	if v == "" {
		return 0, false
	}

	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		if secs < 0 || secs > int64(math.MaxInt64/time.Second) {
			return 0, false
		}

		return time.Duration(secs) * time.Second, true
	}

	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d, true
		}
	}

	return 0, false
}
