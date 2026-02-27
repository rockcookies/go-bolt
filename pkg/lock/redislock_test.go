package lock_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rockcookies/go-bolt/pkg/lock"
)

func setup(t *testing.T) (redis.UniversalClient, *miniredis.Miniredis) {
	t.Helper()
	mini := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mini.Addr()})
	t.Cleanup(func() { client.Close() })
	return client, mini
}

func TestLock_Acquire(t *testing.T) {
	client, _ := setup(t)
	ctx := context.Background()

	lk := lock.TryLock(ctx, client, "test-lock", 5*time.Second)
	require.NotNil(t, lk)

	// Key should exist in Redis.
	exists, err := client.Exists(ctx, "test-lock").Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), exists)
}

func TestLock_Conflict(t *testing.T) {
	client, _ := setup(t)
	ctx := context.Background()

	lk1 := lock.TryLock(ctx, client, "test-lock", 5*time.Second)
	require.NotNil(t, lk1)

	lk2 := lock.TryLock(ctx, client, "test-lock", 5*time.Second)
	assert.Nil(t, lk2)
}

func TestLock_Unlock(t *testing.T) {
	client, _ := setup(t)
	ctx := context.Background()

	lk := lock.TryLock(ctx, client, "test-lock", 5*time.Second)
	require.NotNil(t, lk)
	lk.Unlock(ctx)

	// Should be able to acquire again.
	lk2 := lock.TryLock(ctx, client, "test-lock", 5*time.Second)
	assert.NotNil(t, lk2)
}

func TestLock_Expiry(t *testing.T) {
	client, mini := setup(t)
	ctx := context.Background()

	lk := lock.TryLock(ctx, client, "test-lock", 200*time.Millisecond)
	require.NotNil(t, lk)

	// Fast forward past TTL.
	mini.FastForward(300 * time.Millisecond)

	// Should be able to acquire again (expired).
	lk2 := lock.TryLock(ctx, client, "test-lock", 5*time.Second)
	assert.NotNil(t, lk2)
}

func TestLock_UnlockNil(t *testing.T) {
	ctx := context.Background()
	// Should not panic.
	var lk *lock.RedisLock
	lk.Unlock(ctx)
}
