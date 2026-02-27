package lock

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// unlockScript ensures only the holder who acquired the lock can release it.
var unlockScript = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("del", KEYS[1])
end
return 0
`)

// RedisLock is a simple Redis-based distributed lock using SET NX PX.
type RedisLock struct {
	client redis.UniversalClient
	key    string
	value  string
}

// TryLock attempts to acquire a lock on the given key with the given TTL.
// Returns a *RedisLock if successful, or nil if the lock is already held.
func TryLock(ctx context.Context, client redis.UniversalClient, key string, ttl time.Duration) *RedisLock {
	value := uuid.New().String()
	ok, err := client.SetNX(ctx, key, value, ttl).Result()
	if err != nil || !ok {
		return nil
	}
	return &RedisLock{
		client: client,
		key:    key,
		value:  value,
	}
}

// Unlock releases the lock. It only releases if the value matches (owner check).
func (l *RedisLock) Unlock(ctx context.Context) {
	if l == nil {
		return
	}
	unlockScript.Run(ctx, l.client, []string{l.key}, l.value) //nolint:errcheck
}
