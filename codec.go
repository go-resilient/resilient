package resilient

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
)

// EncodeCachedResponse serializes r, stored under key, for a byte-oriented backend: "GHC2", a big-endian uint32
// metadata length, a big-endian uint64 body length, a big-endian CRC-32C (Castagnoli) of the metadata and body, JSON
// metadata (every field except the body), then the body. Only a SHA-256 of key is stored, so URLs and credentials in
// keys never reach the backend, and an entry holds no request header values. Custom backends can use it to persist
// every field.
func EncodeCachedResponse(key string, r *CachedResponse) ([]byte, error) {
	meta, err := json.Marshal(codecMeta{
		KeyHash:       hashCacheKey(key),
		ETag:          r.ETag,
		LastModified:  r.LastModified,
		StatusCode:    r.StatusCode,
		Header:        r.Header,
		StoredAt:      r.StoredAt,
		RequestTime:   r.RequestTime,
		Uncompressed:  r.Uncompressed,
		VaryFields:    r.VaryFields,
		Generation:    r.Generation,
		URLGeneration: r.URLGeneration,
		MarkedStale:   r.MarkedStale,
	})
	if err != nil {
		return nil, fmt.Errorf("client: encoding cache entry: %w", err)
	}

	if uint64(len(meta)) > math.MaxUint32 {
		return nil, fmt.Errorf("client: encoding cache entry: metadata of %d bytes is too large", len(meta))
	}

	crc := crc32.Update(crc32.Checksum(meta, castagnoli), castagnoli, r.Body)
	out := make([]byte, 0, codecHeader+len(meta)+len(r.Body))
	out = append(out, codecMagic...)
	out = binary.BigEndian.AppendUint32(out, uint32(len(meta))) //nolint:gosec // Bounded by the check above.
	out = binary.BigEndian.AppendUint64(out, uint64(len(r.Body)))
	out = binary.BigEndian.AppendUint32(out, crc)
	out = append(out, meta...)

	return append(out, r.Body...), nil
}

// DecodeCachedResponse reverses EncodeCachedResponse for an entry expected to be stored under key. Malformed input, an
// entry whose length or checksum doesn't match (one cut short by a crash, say), or an entry stored under a different
// key yields an error wrapping ErrCorruptCacheEntry, which a backend should treat as a miss, and may delete. An entry in
// another format version (such as "GHC1", which had no length or checksum) yields one wrapping both
// ErrCacheEntryVersion and ErrCorruptCacheEntry: a miss too, but one to leave in place (see ErrCacheEntryVersion).
func DecodeCachedResponse(key string, data []byte) (*CachedResponse, error) {
	v := len(codecMagic) - 1
	if len(data) < len(codecMagic) || !bytes.Equal(data[:v], codecMagic[:v]) {
		return nil, fmt.Errorf("%w: not a cache entry", ErrCorruptCacheEntry)
	}

	if data[v] != codecMagic[v] {
		return nil, fmt.Errorf("%w: %w %q", ErrCorruptCacheEntry, ErrCacheEntryVersion, data[v])
	}

	if len(data) < codecHeader {
		return nil, fmt.Errorf("%w: truncated header", ErrCorruptCacheEntry)
	}

	n := uint64(binary.BigEndian.Uint32(data[4:8]))
	bodyLen := binary.BigEndian.Uint64(data[8:16])
	crc := binary.BigEndian.Uint32(data[16:codecHeader])

	rest := data[codecHeader:]
	if n > uint64(len(rest)) || bodyLen != uint64(len(rest))-n {
		return nil, fmt.Errorf("%w: lengths (metadata %d, body %d) don't match the entry's %d bytes", ErrCorruptCacheEntry, n, bodyLen, len(rest))
	}

	if crc32.Checksum(rest, castagnoli) != crc {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCorruptCacheEntry)
	}

	var m codecMeta
	if err := json.Unmarshal(rest[:n], &m); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptCacheEntry, err)
	}

	if m.KeyHash != hashCacheKey(key) {
		return nil, fmt.Errorf("%w: stored under a different key", ErrCorruptCacheEntry)
	}

	var body []byte
	if b := rest[n:]; len(b) > 0 {
		body = bytes.Clone(b)
	}

	return &CachedResponse{
		ETag:          m.ETag,
		LastModified:  m.LastModified,
		StatusCode:    m.StatusCode,
		Header:        m.Header,
		Body:          body,
		StoredAt:      m.StoredAt,
		RequestTime:   m.RequestTime,
		Uncompressed:  m.Uncompressed,
		VaryFields:    m.VaryFields,
		Generation:    m.Generation,
		URLGeneration: m.URLGeneration,
		MarkedStale:   m.MarkedStale,
	}, nil
}

func hashCacheKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}
