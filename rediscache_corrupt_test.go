package resilient

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRedisCacheCorruptGetKeepsConcurrentSet(t *testing.T) {
	ctx := context.Background()
	fr := newFakeRedis()
	c := NewRedisCache(setAfterGet{fakeRedis: fr, set: func() {
		require.NoError(t, NewRedisCache(fr).Set(ctx, "k", fullEntry()))
	}})

	fr.data[c.redisKey("k")] = []byte("garbage")

	_, ok, err := c.Get(ctx, "k")
	require.NoError(t, err)
	require.False(t, ok, "the corrupt value is a miss")

	got, ok, err := c.Get(ctx, "k")
	require.NoError(t, err)
	require.True(t, ok, "the value the concurrent Set stored should survive")
	require.Equal(t, fullEntry().Body, got.Body)
}

type setAfterGet struct {
	*fakeRedis
	set func()
}

func (s setAfterGet) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := s.fakeRedis.Get(ctx, key)
	if string(v) == "garbage" {
		s.set()
	}

	return v, err
}
