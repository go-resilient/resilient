package resilient

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

func varyFields(h http.Header) (fields []string, star bool) {
	for _, line := range h.Values(HeaderVary) {
		for _, f := range strings.Split(line, ",") {
			f = strings.TrimSpace(f)
			switch f {
			case "":
			case "*":
				return nil, true
			default:
				fields = append(fields, http.CanonicalHeaderKey(f))
			}
		}
	}

	slices.Sort(fields)

	return slices.Compact(fields), false
}

func variantKey(key string, fields []string, req http.Header) string {
	var b strings.Builder

	for _, f := range fields {
		// Count and length-prefix the values so an absent header, an empty one, and values containing commas can never
		// encode alike.
		values := headerValuesAnySpelling(req, f)
		b.WriteString(f + ":" + strconv.Itoa(len(values)))

		for _, v := range values {
			b.WriteString(":" + strconv.Itoa(len(v)) + ":" + v)
		}

		b.WriteByte('\n')
	}

	sum := sha256.Sum256([]byte(b.String()))

	return key + " vary:" + hex.EncodeToString(sum[:])
}

// headerValuesAnySpelling returns the values of the header named canonical, which the transport sends whatever the
// spelling of its key in h: those under the canonical key first, then those under other spellings in sorted order.
func headerValuesAnySpelling(h http.Header, canonical string) []string {
	values := h[canonical]

	var raws []string

	for raw := range h {
		if raw != canonical && http.CanonicalHeaderKey(raw) == canonical {
			raws = append(raws, raw)
		}
	}

	if len(raws) == 0 {
		return values
	}

	slices.Sort(raws)

	values = slices.Clone(values)
	for _, raw := range raws {
		values = append(values, h[raw]...)
	}

	return values
}

func varyStar(h http.Header) bool {
	_, star := varyFields(h)
	return star
}
