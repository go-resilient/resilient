package resilient

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A comma or an escaped quote inside a quoted-string value doesn't end the directive (RFC 9110 §5.6.4, RFC 9111 §5.2).
func TestParseCacheControlQuotedStrings(t *testing.T) {
	testCases := []struct {
		name  string
		field string
		want  cacheControl
	}{
		{
			name:  "comma in quoted value",
			field: `private="x, max-age=9999"`,
			want:  cacheControl{"private": "x, max-age=9999"},
		},
		{
			name:  "directives around a quoted list",
			field: `no-cache="Set-Cookie, X-Foo", max-age=60`,
			want:  cacheControl{"no-cache": "Set-Cookie, X-Foo", "max-age": "60"},
		},
		{
			name:  "escaped quote",
			field: `private="a\", max-age=9999", public`,
			want:  cacheControl{"private": `a", max-age=9999`, "public": ""},
		},
		{
			name:  "unterminated quote runs to the end",
			field: `private="x, max-age=9999`,
			want:  cacheControl{"private": "x, max-age=9999"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, parseCacheControl(http.Header{"Cache-Control": {tc.field}}))
		})
	}
}
