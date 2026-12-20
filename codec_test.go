package resilient

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCodecRoundTrip(t *testing.T) {
	want := fullEntry()
	data, err := EncodeCachedResponse("GET http://x/y", want)
	require.NoError(t, err)
	got, err := DecodeCachedResponse("GET http://x/y", data)
	require.NoError(t, err)
	assertSameEntry(t, got, want)
}

func TestCodecMarker(t *testing.T) {
	want := &CachedResponse{VaryFields: []string{"Accept-Language"}, Generation: "0123456789abcdef0123456789abcdef",
		StoredAt: time.Unix(1, 0).UTC()}
	data, _ := EncodeCachedResponse("k", want)
	got, err := DecodeCachedResponse("k", data)
	require.NoError(t, err)
	require.Equal(t, 0, got.StatusCode)
	require.Nil(t, got.Body)
	require.Nil(t, got.Header)
	assertSameEntry(t, got, want)
}

func TestCodecEmptyBody(t *testing.T) {
	data, _ := EncodeCachedResponse("k", &CachedResponse{StatusCode: 200, Body: []byte{}})
	got, err := DecodeCachedResponse("k", data)
	require.NoError(t, err)
	require.Nil(t, got.Body, "empty body")
}

func TestDecodeCachedResponseCorrupt(t *testing.T) {
	frame := func(magic string, n uint32, rest string) []byte {
		b := append([]byte(magic), 0, 0, 0, 0)
		binary.BigEndian.PutUint32(b[len(magic):], n)

		return append(b, rest...)
	}

	testCases := []struct {
		name string
		data []byte
	}{
		{name: "nil", data: nil},
		{name: "short", data: []byte("GHC")},
		{name: "bad magic", data: frame("XXX1", 2, "{}")},
		{name: "bad version", data: frame("GHC9", 2, "{}")},
		{name: "old version", data: frame("GHC1", 2, "{}")},
		{name: "short header", data: frame("GHC2", 2, "{}")},
		{name: "length overflow", data: codecFrame(t, 100, []byte("{}"), nil)},
		{name: "max length", data: codecFrame(t, 0xFFFFFFFF, []byte("{}"), nil)},
		{name: "bad json", data: codecFrame(t, 3, []byte("{x}"), nil)},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeCachedResponse("k", tc.data)
			assert.ErrorIs(t, err, ErrCorruptCacheEntry)
		})
	}
}

func TestDecodeIgnoresUnknownFields(t *testing.T) {
	meta := `{"keyHash":"` + hashCacheKey("k") + `","statusCode":200,"fromTheFuture":1}`
	data := codecFrame(t, -1, []byte(meta), []byte("body"))
	got, err := DecodeCachedResponse("k", data)
	require.NoError(t, err)
	require.Equal(t, 200, got.StatusCode)
	require.Equal(t, "body", string(got.Body))
}

func TestHashCacheKey(t *testing.T) {
	h := hashCacheKey("GET http://x")
	require.Len(t, h, 64)
	require.Equal(t, h, hashCacheKey("GET http://x"))
	require.NotEqual(t, h, hashCacheKey("GET http://y"))
}

func TestCodecDoesNotStoreKeyInPlaintext(t *testing.T) {
	key := "GET https://api.example.com/v1/items?token=s3cret auth:abc"
	data, err := EncodeCachedResponse(key, fullEntry())
	require.NoError(t, err)

	for _, secret := range []string{"token=s3cret", "api.example.com", "auth:abc"} {
		assert.NotContains(t, string(data), secret, "encoded entry")
	}

	_, err = DecodeCachedResponse("GET https://other", data)
	assert.ErrorIs(t, err, ErrCorruptCacheEntry, "decoding under the wrong key")
	_, err = DecodeCachedResponse(key, data)
	assert.NoError(t, err, "decoding under the right key")
}

func TestCachedResponseStoresNoRequestHeaders(t *testing.T) {
	typ := reflect.TypeFor[CachedResponse]()
	for i := range typ.NumField() {
		if f := typ.Field(i); f.Type == reflect.TypeFor[http.Header]() {
			assert.Equal(t, "Header", f.Name,
				"CachedResponse.%s is an http.Header; request header values must never be stored", f.Name)
		}
	}
}

func TestCodecMetadataMembers(t *testing.T) {
	allowed := []string{"keyHash", "etag", "lastModified", "statusCode", "header", "storedAt", "requestTime", "uncompressed", "varyFields",
		"generation", "markedStale"}

	testCases := []struct {
		name  string
		entry *CachedResponse
	}{
		{name: "variant", entry: fullEntry()},
		{name: "marker", entry: &CachedResponse{VaryFields: []string{"Cookie"}, StoredAt: time.Unix(1, 0).UTC()}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := EncodeCachedResponse("k", tc.entry)
			require.NoError(t, err)

			n := binary.BigEndian.Uint32(data[4:8])

			var meta map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(data[codecHeader:codecHeader+n], &meta))

			for member := range meta {
				assert.Contains(t, allowed, member, "metadata member")
			}
		})
	}
}

func TestDecodeIgnoresLegacyVaryMember(t *testing.T) {
	meta := `{"keyHash":"` + hashCacheKey("k") + `","etag":"\"v1\"","statusCode":200,"header":{"Content-Type":["text/plain"]},"vary":{"Cookie":["sid=x"]}}`
	data := codecFrame(t, -1, []byte(meta), []byte("body"))
	got, err := DecodeCachedResponse("k", data)
	require.NoError(t, err)

	want := &CachedResponse{ETag: `"v1"`, StatusCode: 200, Header: http.Header{"Content-Type": {"text/plain"}}, Body: []byte("body")}
	assertSameEntry(t, got, want)
}

func TestDecodeWithoutGeneration(t *testing.T) {
	meta := `{"keyHash":"` + hashCacheKey("k") + `","statusCode":0,"storedAt":"2026-01-02T03:04:05Z","requestTime":"0001-01-01T00:00:00Z","varyFields":["Accept-Language"]}`
	got, err := DecodeCachedResponse("k", codecFrame(t, -1, []byte(meta), nil))
	require.NoError(t, err)
	require.Equal(t, []string{"Accept-Language"}, got.VaryFields)
	require.Empty(t, got.Generation)
}

func assertSameEntry(t *testing.T, got, want *CachedResponse) {
	t.Helper()
	require.Equal(t, want.ETag, got.ETag, "ETag")
	require.Equal(t, want.LastModified, got.LastModified, "LastModified")
	require.Equal(t, want.StatusCode, got.StatusCode, "StatusCode")
	require.Equal(t, want.Uncompressed, got.Uncompressed, "Uncompressed")
	require.Equal(t, want.MarkedStale, got.MarkedStale, "MarkedStale")
	require.WithinDuration(t, want.StoredAt, got.StoredAt, 0, "StoredAt")
	require.WithinDuration(t, want.RequestTime, got.RequestTime, 0, "RequestTime")
	require.Equal(t, string(want.Body), string(got.Body), "Body")
	require.Equal(t, want.VaryFields, got.VaryFields, "VaryFields")
	require.Equal(t, want.Generation, got.Generation, "Generation")
	require.Equal(t, want.Header, got.Header, "Header")
}

func fullEntry() *CachedResponse {
	t0 := time.Date(2026, 9, 27, 10, 11, 12, 123456789, time.UTC)

	return &CachedResponse{
		ETag:         `"v1"`,
		LastModified: "Mon, 02 Jan 2023 00:00:00 GMT",
		StatusCode:   200,
		Header:       http.Header{"Content-Type": {"application/json"}, "X-Multi": {"a", "b"}},
		Body:         []byte(`{"ok":true}`),
		StoredAt:     t0,
		RequestTime:  t0.Add(-150 * time.Millisecond),
		Uncompressed: true,
		Generation:   "fedcba9876543210fedcba9876543210",
		MarkedStale:  true,
	}
}

func codecFrame(t *testing.T, metaLen int64, meta, body []byte) []byte {
	t.Helper()

	if metaLen < 0 {
		metaLen = int64(len(meta))
	}

	rest := append(bytes.Clone(meta), body...)
	out := append([]byte(nil), codecMagic...)
	out = binary.BigEndian.AppendUint32(out, uint32(metaLen))
	out = binary.BigEndian.AppendUint64(out, uint64(len(body)))
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(rest, castagnoli))

	return append(out, rest...)
}
