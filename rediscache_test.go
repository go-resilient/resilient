package resilient

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedisCacheRoundTripAndKeys(t *testing.T) {
	fr := newFakeRedis()
	c := NewRedisCache(fr)
	ctx := context.Background()
	want := fullEntry()
	require.NoError(t, c.Set(ctx, "GET http://x", want))

	rkey := "go-resilient:" + hashCacheKey("GET http://x")
	require.Contains(t, fr.data, rkey, "stored keys")
	require.Equal(t, 24*time.Hour, fr.ttls[rkey], "ttl")

	got, ok, err := c.Get(ctx, "GET http://x")
	require.NoError(t, err)
	require.True(t, ok, "Get: want a hit")
	assertSameEntry(t, got, want)
	require.NoError(t, c.Delete(ctx, "GET http://x"), "Delete")
	require.Empty(t, fr.data, "left after Delete")
}

func TestRedisCacheOptions(t *testing.T) {
	fr := newFakeRedis()
	c := NewRedisCache(fr, WithRedisPrefix("app:"), WithRedisTTL(0))
	_ = c.Set(context.Background(), "k", fullEntry())

	rkey := "app:" + hashCacheKey("k")
	require.Contains(t, fr.ttls, rkey, "ttls")
	require.Zero(t, fr.ttls[rkey], "want no expiry")
}

func TestRedisCacheMiss(t *testing.T) {
	c := NewRedisCache(newFakeRedis())
	_, ok, err := c.Get(context.Background(), "missing")
	require.NoError(t, err, "miss")
	require.False(t, ok, "miss")
}

func TestRedisCacheBackendErrors(t *testing.T) {
	testCases := []struct {
		name string
		call func(ctx context.Context, c *RedisCache) error
	}{
		{
			name: "Get",
			call: func(ctx context.Context, c *RedisCache) error {
				_, _, err := c.Get(ctx, "k")
				return err
			},
		},
		{name: "Set", call: func(ctx context.Context, c *RedisCache) error { return c.Set(ctx, "k", fullEntry()) }},
		{name: "Delete", call: func(ctx context.Context, c *RedisCache) error { return c.Delete(ctx, "k") }},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			fr := newFakeRedis()
			c := NewRedisCache(fr)
			boom := errors.New("connection refused")
			fr.err = boom
			assert.ErrorIs(t, tc.call(context.Background(), c), boom)
		})
	}
}

func TestRedisCacheCorruptAndMismatchedValues(t *testing.T) {
	fr := newFakeRedis()
	c := NewRedisCache(fr)
	ctx := context.Background()
	rkey := "go-resilient:" + hashCacheKey("k")

	fr.data[rkey] = []byte("garbage")
	_, ok, err := c.Get(ctx, "k")
	require.NoError(t, err, "corrupt")
	require.False(t, ok, "corrupt: want a miss")
	require.Empty(t, fr.dels, "corrupt: want it left for the next Set, not deleted")

	other, _ := EncodeCachedResponse("other", fullEntry())
	fr.data[rkey] = other
	_, ok, err = c.Get(ctx, "k")
	require.NoError(t, err, "mismatched key")
	require.False(t, ok, "mismatched key: want a miss")
}

func TestRedisCacheIntegration(t *testing.T) {
	backendIntegration(t, func(t *testing.T) Cache { return NewRedisCache(newFakeRedis()) })
}

var _ Cache = (*RedisCache)(nil)

type fakeRedis struct {
	mu   sync.Mutex
	data map[string][]byte
	ttls map[string]time.Duration
	dels []string
	err  error
}

func (f *fakeRedis) Del(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.dels = append(f.dels, key)
	if f.err != nil {
		return f.err
	}

	delete(f.data, key)

	return nil
}

func (f *fakeRedis) Get(_ context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err != nil {
		return nil, f.err
	}

	return f.data[key], nil
}

func (f *fakeRedis) Set(_ context.Context, key string, v []byte, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err != nil {
		return f.err
	}

	f.data[key] = slices.Clone(v)
	f.ttls[key] = ttl

	return nil
}

func newFakeRedis() *fakeRedis {
	return &fakeRedis{data: map[string][]byte{}, ttls: map[string]time.Duration{}}
}
