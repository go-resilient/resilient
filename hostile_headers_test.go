package resilient

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseSFListManyParametersIsLinear(t *testing.T) {
	const n = 100_000

	var b strings.Builder

	b.WriteString("x")

	for i := range n {
		fmt.Fprintf(&b, ";a%d", i)
	}

	var (
		items []sfItem
		ok    bool
	)

	finishesWithin(t, hostileHeaderLimit, func() { items, ok = parseSFList(b.String()) })
	require.True(t, ok)
	require.Len(t, items, 1)
	require.Len(t, items[0].params, n)

	last, found := items[0].param(fmt.Sprintf("a%d", n-1))
	require.True(t, found, "last parameter")
	require.True(t, last.flag)
}

// A duplicate parameter key keeps its first position and its last value (RFC 9651, section 4.2.3.2).
func TestParseSFListDuplicateParameterKeepsLastValue(t *testing.T) {
	items, ok := parseSFList("x;a=1;b=2;a=3")
	require.True(t, ok)
	require.Len(t, items, 1)

	require.Len(t, items[0].params, 2)
	require.Equal(t, "a", items[0].params[0].key)
	require.EqualValues(t, 3, items[0].params[0].value.num)
	require.Equal(t, "b", items[0].params[1].key)
}

func TestMergeReportManyMethodsIsLinear(t *testing.T) {
	const n = 100_000

	finishesWithin(t, hostileHeaderLimit, func() {
		var reports []rateReport

		byMethod := make(map[string]int)
		for i := range n {
			reports = mergeReport(reports, byMethod, rateReport{method: fmt.Sprintf("M%d", i)})
		}

		require.Len(t, reports, n)
	})
}

func TestRateLimitFieldsOverLimitIgnored(t *testing.T) {
	now := time.Now()

	for name, size := range map[string]int{"within the limit": maxRateLimitFieldBytes, "over the limit": maxRateLimitFieldBytes + 1} {
		read := size <= maxRateLimitFieldBytes

		t.Run(name, func(t *testing.T) {
			h := http.Header{}
			h.Set(HeaderRateLimit, padSFItem(`"p";r=0;t=60`, size))
			assert.Equal(t, read, len(rateLimitReports(h, http.MethodGet, now, false, nil)) > 0, "RateLimit read")

			h = http.Header{}
			h.Set(HeaderRateLimitPolicy, padSFItem(`"p";q=10;w=60`, size))
			_, ok := rateLimitPolicies(h)
			assert.Equal(t, read, ok, "RateLimit-Policy read")

			h = http.Header{}
			h.Set(HeaderRateLimitPartition, padSFItem(`"p";method=POST`, size))
			assert.Equal(t, read, rateLimitPartitions(h, http.MethodGet) != nil, "RateLimit-Partition read")
		})
	}
}

func finishesWithin(t *testing.T, d time.Duration, f func()) {
	t.Helper()

	done := make(chan struct{})

	go func() {
		defer close(done)

		f()
	}()

	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("did not finish within %s", d)
	}
}

func padSFItem(item string, size int) string {
	var b strings.Builder

	b.WriteString(item)

	for size-b.Len() > 70 {
		b.WriteString(";k" + strings.Repeat("a", 60))
	}

	b.WriteString(";k" + strings.Repeat("a", size-b.Len()-2))

	return b.String()
}
