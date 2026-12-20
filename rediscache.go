package resilient

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// WithRedisPrefix sets the key prefix (default "go-resilient:").
func WithRedisPrefix(prefix string) RedisCacheOption {
	return func(c *RedisCache) { c.prefix = prefix }
}

// WithRedisTTL sets how long entries live in Redis after their last write (default 24h; 0 means no expiry). Every 304
// refresh rewrites the entry. A Vary marker is written only when it is created, never again, so that a store can't
// write back a marker an invalidation deleted: once it expires, the variants stored under it are fetched again. If the
// RedisClient implements RedisExpirer, a marker's TTL is renewed, with Expire, each time a variant is stored under it
// (a first fetch or a 304 refresh), so it lives as long as its most recently stored variant; otherwise it expires ttl
// after it was created, however often its variants are used. A URL's generation record (see NewCacheTransport) is
// written once too, with SetNX if the RedisClient is a RedisAdder, and renewed likewise each time an entry is stored
// under it; once it expires, those entries are fetched again. Renewal goes through RedisCache.Renew (see
// CacheRenewer), which a Cache wrapping the RedisCache must forward for markers and records to be renewed.
//
// With ttl 0, nothing expires, records included: there is one per URL with entries stored (a record whose GET stored
// nothing is deleted again, and an invalidation deletes its URL's), so records grow with the entries, by at most one
// key per URL; bound both with Redis's maxmemory and an eviction policy, under which a record evicted before its
// entries only costs misses.
func WithRedisTTL(ttl time.Duration) RedisCacheOption {
	return func(c *RedisCache) { c.ttl = max(ttl, 0) }
}

// RedisCache is a Cache stored in Redis through a RedisClient. Keys are the prefix plus the SHA-256 of the cache key
// and values use EncodeCachedResponse (which stores only that hash), so cache keys — URLs, credential hashes —
// never appear in Redis. Response headers and bodies are stored as received. A value that doesn't decode, whether corrupt
// or in another release's format (see ErrCacheEntryVersion), is a miss left in place until a Set replaces it or its
// TTL expires it: a Del could remove a valid value a concurrent Set had just stored.
// It is a CacheRenewer and a CacheAdder: a Cache that wraps it should forward Renew (see WithRedisTTL) and Add to it.
type RedisCache struct {
	client RedisClient
	prefix string
	ttl    time.Duration
}

// NewRedisCache returns a RedisCache over client.
func NewRedisCache(client RedisClient, opts ...RedisCacheOption) *RedisCache {
	c := &RedisCache{client: client, prefix: "go-resilient:", ttl: 24 * time.Hour}
	for _, opt := range opts {
		opt(c)
	}

	return c
}

func (c *RedisCache) redisKey(key string) string { return c.prefix + hashCacheKey(key) }

// Get implements [Cache], reading the entry stored for key.
func (c *RedisCache) Get(ctx context.Context, key string) (*CachedResponse, bool, error) {
	rkey := c.redisKey(key)

	data, err := c.client.Get(ctx, rkey)
	if err != nil {
		return nil, false, err
	}

	if data == nil {
		return nil, false, nil
	}

	r, err := DecodeCachedResponse(key, data)
	if err != nil {
		// A miss, left in place: Redis can't delete the key only if it still holds this value, so a Del could remove a
		// valid value a concurrent Set has just stored. The next Set replaces it, or its TTL expires it.
		return nil, false, nil
	}

	return r, true, nil
}

// Set implements [Cache], storing r for key.
func (c *RedisCache) Set(ctx context.Context, key string, r *CachedResponse) error {
	data, err := EncodeCachedResponse(key, r)
	if err != nil {
		return err
	}

	return c.client.Set(ctx, c.redisKey(key), data, c.ttl)
}

// Add stores r under key unless key holds a value already, with SetNX (see CacheAdder). It returns an error wrapping
// [errors.ErrUnsupported], without calling Redis, if the RedisClient isn't a RedisAdder.
func (c *RedisCache) Add(ctx context.Context, key string, r *CachedResponse) (bool, error) {
	adder, ok := c.client.(RedisAdder)
	if !ok {
		return false, fmt.Errorf("client: RedisCache can't add entries without a RedisAdder: %w", errors.ErrUnsupported)
	}

	data, err := EncodeCachedResponse(key, r)
	if err != nil {
		return false, err
	}

	return adder.SetNX(ctx, c.redisKey(key), data, c.ttl)
}

// Renew renews the TTL of key's entry without rewriting it (see CacheRenewer). Expire doesn't create a key, so it never
// restores a deleted entry. It returns an error wrapping [errors.ErrUnsupported], without calling Redis, if the
// RedisClient isn't a RedisExpirer or entries don't expire (WithRedisTTL(0)).
func (c *RedisCache) Renew(ctx context.Context, key string) error {
	expirer, ok := c.client.(RedisExpirer)
	if !ok || c.ttl <= 0 {
		return fmt.Errorf("client: RedisCache can't renew entries without a RedisExpirer and a TTL: %w",
			errors.ErrUnsupported)
	}

	return expirer.Expire(ctx, c.redisKey(key), c.ttl)
}

// Delete implements [Cache], removing the entry stored for key.
func (c *RedisCache) Delete(ctx context.Context, key string) error {
	return c.client.Del(ctx, c.redisKey(key))
}

// Clear deletes every key under the cache's prefix that holds an entry (the prefix followed by a SHA-256 in hex), and
// no other. It needs the RedisClient to be a RedisScanner: otherwise it returns an error wrapping
// [errors.ErrUnsupported].
func (c *RedisCache) Clear(ctx context.Context) error {
	scanner, ok := c.client.(RedisScanner)
	if !ok {
		return fmt.Errorf("client: RedisCache.Clear needs a RedisClient that implements RedisScanner: %w",
			errors.ErrUnsupported)
	}

	keys, err := scanner.Scan(ctx, escapeRedisGlob(c.prefix)+"*")
	if err != nil {
		return fmt.Errorf("client: clearing redis cache: %w", err)
	}

	var errs []error

	for _, k := range keys {
		if rest, ok := strings.CutPrefix(k, c.prefix); ok && isEntryName(rest) {
			if err := c.client.Del(ctx, k); err != nil {
				errs = append(errs, err)
			}
		}
	}

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("client: clearing redis cache: %w", err)
	}

	return nil
}

// escapeRedisGlob escapes the characters special in a Redis glob pattern, so that s matches only itself.
func escapeRedisGlob(s string) string {
	var b strings.Builder

	for _, r := range s {
		if strings.ContainsRune(`*?[]\`, r) {
			b.WriteByte('\\')
		}

		b.WriteRune(r)
	}

	return b.String()
}
