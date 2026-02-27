package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rockcookies/go-bolt/pkg/lock"
)

// ---- Key constants and builders (mirror of server/keys.go) -------------------

const (
	prefixMsg         = "camellia_delay_queue_msg"
	prefixWaiting     = "camellia_delay_queue_waiting"
	prefixReady       = "camellia_delay_queue_ready"
	prefixAck         = "camellia_delay_queue_ack"
	prefixTopics      = "camellia_delay_queue_topics"
	prefixTopicsTmp   = "camellia_delay_queue_topics_tmp"
	prefixActiveTag   = "camellia_delay_queue_active_tag"
	prefixInactiveTag = "camellia_delay_queue_inactive_tag"
	prefixPublish     = "camellia_delay_queue_publish"

	bucketTopics    = "topics"
	bucketTopicsTmp = "topics_tmp"

	separator = "|"
)

func buildKey(parts ...string) string { return strings.Join(parts, separator) }

func hashTag(ns, topic string) string {
	return "{" + separator + ns + separator + topic + separator + "}"
}

func msgKey(ns, topic, msgID string) string  { return buildKey(prefixMsg, ns, topic, msgID) }
func waitingKey(ns, topic string) string     { return buildKey(prefixWaiting, hashTag(ns, topic)) }
func readyKey(ns, topic string) string       { return buildKey(prefixReady, hashTag(ns, topic)) }
func ackKey(ns, topic string) string         { return buildKey(prefixAck, hashTag(ns, topic)) }
func topicsKey(ns string) string             { return buildKey(prefixTopics, ns) }
func topicsTmpKey(ns string) string          { return buildKey(prefixTopicsTmp, ns) }
func activeTagKey(ns, topic string) string   { return buildKey(prefixActiveTag, ns, topic) }
func inactiveTagKey(ns, topic string) string { return buildKey(prefixInactiveTag, ns, topic) }
func publishChannel(ns string) string        { return buildKey(prefixPublish, ns) }

// ---- Lua scripts (mirrors of server/scripts.go) ------------------------------

// pullMsgScript atomically pops a msgID from the ready LIST and adds it to the ack ZSET.
var pullMsgScript = redis.NewScript(`
local msgid = redis.call("rpop", KEYS[1])
if msgid then
  redis.call("zadd", KEYS[2], ARGV[1], tostring(msgid))
end
return msgid
`)

// zremLpushScript atomically removes N msgIDs from a source ZSET and pushes them to a dest LIST.
var zremLpushScript = redis.NewScript(`
local k = tonumber(ARGV[1]) + 1
for i = 2, k do
  redis.call('zrem', KEYS[1], ARGV[i])
  redis.call('lpush', KEYS[2], ARGV[i])
end
return 1
`)

// ---- RDB implementation -------------------------------------------------------

// RDB is the Redis-backed implementation of [Broker].
type RDB struct {
	client redis.UniversalClient
	ns     string
}

// NewRDB creates a new RDB broker with the given Redis client and namespace.
func NewRDB(client redis.UniversalClient, ns string) *RDB {
	return &RDB{client: client, ns: ns}
}

// Namespace implements Broker.
func (r *RDB) Namespace() string { return r.ns }

// Close implements Broker.
func (r *RDB) Close() error { return r.client.Close() }

// ---- Message body ------------------------------------------------------------

func (r *RDB) SaveMsgNX(ctx context.Context, topic, msgID, data string, ttl time.Duration) (bool, error) {
	return r.client.SetNX(ctx, msgKey(r.ns, topic, msgID), data, ttl).Result()
}

func (r *RDB) SaveMsg(ctx context.Context, topic, msgID, data string, ttl time.Duration) error {
	return r.client.Set(ctx, msgKey(r.ns, topic, msgID), data, ttl).Err()
}

func (r *RDB) GetMsg(ctx context.Context, topic, msgID string) (string, error) {
	result, err := r.client.Get(ctx, msgKey(r.ns, topic, msgID)).Result()
	if err == redis.Nil {
		return "", nil
	}
	return result, err
}

// GetMsgMulti performs MGET and returns a slice of the same length as msgIDs.
// Nil entries indicate absent keys.
func (r *RDB) GetMsgMulti(ctx context.Context, topic string, msgIDs []string) ([]interface{}, error) {
	keys := make([]string, len(msgIDs))
	for i, id := range msgIDs {
		keys[i] = msgKey(r.ns, topic, id)
	}
	return r.client.MGet(ctx, keys...).Result()
}

func (r *RDB) DeleteMsg(ctx context.Context, topic, msgID string) error {
	return r.client.Del(ctx, msgKey(r.ns, topic, msgID)).Err()
}

// ---- Waiting queue -----------------------------------------------------------

func (r *RDB) EnqueueWaiting(ctx context.Context, topic, msgID string, triggerTime int64) error {
	return r.client.ZAdd(ctx, waitingKey(r.ns, topic), redis.Z{
		Score: float64(triggerTime), Member: msgID,
	}).Err()
}

func (r *RDB) GetDueWaiting(ctx context.Context, topic string, maxScore, limit int64) ([]string, error) {
	return r.client.ZRangeByScore(ctx, waitingKey(r.ns, topic), &redis.ZRangeBy{
		Min: "0", Max: fmt.Sprintf("%d", maxScore),
		Offset: 0, Count: limit,
	}).Result()
}

func (r *RDB) RemoveFromWaiting(ctx context.Context, topic string, msgIDs ...interface{}) error {
	return r.client.ZRem(ctx, waitingKey(r.ns, topic), msgIDs...).Err()
}

func (r *RDB) WaitingQueueLen(ctx context.Context, topic string) (int64, error) {
	return r.client.ZCard(ctx, waitingKey(r.ns, topic)).Result()
}

// ---- Ready queue -------------------------------------------------------------

func (r *RDB) EnqueueReady(ctx context.Context, topic string, msgIDs ...interface{}) error {
	return r.client.LPush(ctx, readyKey(r.ns, topic), msgIDs...).Err()
}

func (r *RDB) PullFromReady(ctx context.Context, topic string, ackDeadline int64) (string, error) {
	result, err := pullMsgScript.Run(ctx, r.client,
		[]string{readyKey(r.ns, topic), ackKey(r.ns, topic)},
		ackDeadline).Result()
	if err != nil || result == nil {
		return "", err
	}
	return fmt.Sprintf("%v", result), nil
}

func (r *RDB) RemoveFromReady(ctx context.Context, topic, msgID string) error {
	return r.client.LRem(ctx, readyKey(r.ns, topic), 1, msgID).Err()
}

func (r *RDB) ReadyQueueLen(ctx context.Context, topic string) (int64, error) {
	return r.client.LLen(ctx, readyKey(r.ns, topic)).Result()
}

func (r *RDB) GetReadyMsgIDs(ctx context.Context, topic string, offset, count int64) ([]string, error) {
	return r.client.LRange(ctx, readyKey(r.ns, topic), offset, offset+count-1).Result()
}

// ---- Ack queue ---------------------------------------------------------------

func (r *RDB) GetDueAck(ctx context.Context, topic string, maxScore, limit int64) ([]string, error) {
	return r.client.ZRangeByScore(ctx, ackKey(r.ns, topic), &redis.ZRangeBy{
		Min: "0", Max: fmt.Sprintf("%d", maxScore),
		Offset: 0, Count: limit,
	}).Result()
}

func (r *RDB) RemoveFromAck(ctx context.Context, topic string, msgIDs ...interface{}) error {
	return r.client.ZRem(ctx, ackKey(r.ns, topic), msgIDs...).Err()
}

func (r *RDB) AckQueueLen(ctx context.Context, topic string) (int64, error) {
	return r.client.ZCard(ctx, ackKey(r.ns, topic)).Result()
}

// ---- Atomic moves (Lua) ------------------------------------------------------

func (r *RDB) MoveWaitingToReady(ctx context.Context, topic string, msgIDs []string) error {
	return r.moveZSetToList(ctx, waitingKey(r.ns, topic), readyKey(r.ns, topic), msgIDs)
}

func (r *RDB) MoveAckToReady(ctx context.Context, topic string, msgIDs []string) error {
	return r.moveZSetToList(ctx, ackKey(r.ns, topic), readyKey(r.ns, topic), msgIDs)
}

func (r *RDB) moveZSetToList(ctx context.Context, srcKey, dstKey string, msgIDs []string) error {
	args := make([]interface{}, 0, len(msgIDs)+1)
	args = append(args, len(msgIDs))
	for _, id := range msgIDs {
		args = append(args, id)
	}
	err := zremLpushScript.Run(ctx, r.client, []string{srcKey, dstKey}, args...).Err()
	if err != nil && err != redis.Nil {
		return err
	}
	return nil
}

// ---- Topic registry ----------------------------------------------------------

func (r *RDB) GetAllTopics(ctx context.Context) ([]string, error) {
	m1, err1 := r.client.ZRangeByScore(ctx, topicsKey(r.ns), &redis.ZRangeBy{Min: "-inf", Max: "+inf"}).Result()
	m2, err2 := r.client.ZRangeByScore(ctx, topicsTmpKey(r.ns), &redis.ZRangeBy{Min: "-inf", Max: "+inf"}).Result()

	if err1 != nil && err2 != nil {
		return nil, err1
	}
	all := append(m1, m2...)

	seen := make(map[string]struct{}, len(all))
	deduped := all[:0]
	for _, t := range all {
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			deduped = append(deduped, t)
		}
	}
	return deduped, nil
}

func (r *RDB) RegisterTopic(ctx context.Context, topic string, score float64) error {
	return r.client.ZAdd(ctx, topicsKey(r.ns), redis.Z{Score: score, Member: topic}).Err()
}

func (r *RDB) GetTopicScore(ctx context.Context, bucket, topic string) (float64, error) {
	key := r.bucketKey(bucket)
	return r.client.ZScore(ctx, key, topic).Result()
}

func (r *RDB) AddTopicToTmp(ctx context.Context, topic string, score float64) error {
	return r.client.ZAdd(ctx, topicsTmpKey(r.ns), redis.Z{Score: score, Member: topic}).Err()
}

func (r *RDB) RemoveTopicFromPrimary(ctx context.Context, topic string) error {
	return r.client.ZRem(ctx, topicsKey(r.ns), topic).Err()
}

func (r *RDB) RemoveTopicFromTmp(ctx context.Context, topic string) error {
	return r.client.ZRem(ctx, topicsTmpKey(r.ns), topic).Err()
}

func (r *RDB) bucketKey(bucket string) string {
	switch bucket {
	case bucketTopicsTmp:
		return topicsTmpKey(r.ns)
	default:
		return topicsKey(r.ns)
	}
}

// ---- Activity / inactivity tags ---------------------------------------------

func (r *RDB) SetActiveTag(ctx context.Context, topic, timestamp string, ttl time.Duration) error {
	return r.client.Set(ctx, activeTagKey(r.ns, topic), timestamp, ttl).Err()
}

func (r *RDB) GetActiveTag(ctx context.Context, topic string) (string, error) {
	result, err := r.client.Get(ctx, activeTagKey(r.ns, topic)).Result()
	if err == redis.Nil {
		return "", nil
	}
	return result, err
}

func (r *RDB) SetInactiveTag(ctx context.Context, topic string, ttl time.Duration) error {
	return r.client.Set(ctx, inactiveTagKey(r.ns, topic), fmt.Sprintf("%d", time.Now().UnixMilli()), ttl).Err()
}

func (r *RDB) GetInactiveTag(ctx context.Context, topic string) error {
	_, err := r.client.Get(ctx, inactiveTagKey(r.ns, topic)).Result()
	return err
}

func (r *RDB) Del(ctx context.Context, keys ...string) error {
	return r.client.Del(ctx, keys...).Err()
}

func (r *RDB) InactiveTagKey(topic string) string {
	return inactiveTagKey(r.ns, topic)
}

func (r *RDB) ActiveTagKey(topic string) string {
	return activeTagKey(r.ns, topic)
}

// ---- PubSub ------------------------------------------------------------------

func (r *RDB) PublishReadyEvent(ctx context.Context, topic string) error {
	payload, _ := json.Marshal(map[string]string{"topic": topic})
	return r.client.Publish(ctx, publishChannel(r.ns), string(payload)).Err()
}

func (r *RDB) Subscribe(ctx context.Context) *redis.PubSub {
	return r.client.Subscribe(ctx, publishChannel(r.ns))
}

// BucketTopics is the bucket name for the primary topics ZSET.
const BucketTopics = bucketTopics

// BucketTopicsTmp is the bucket name for the inactive-pending topics ZSET.
const BucketTopicsTmp = bucketTopicsTmp

// ---- Distributed locking --------------------------------------------------

const prefixCheckLock = "camellia_delay_queue_check_"
const lockSuffix = "~lock"

func lockKey(kind, ns, topic string) string {
	return buildKey(prefixCheckLock+kind, ns, topic, lockSuffix)
}

// lockerAdapter bridges lock.RedisLock to the Locker interface.
type lockerAdapter struct{ inner *lock.RedisLock }

func (la *lockerAdapter) Unlock(ctx context.Context) { la.inner.Unlock(ctx) }

// TryLock implements Broker.TryLock.
func (r *RDB) TryLock(ctx context.Context, key string, ttl time.Duration) Locker {
	rl := lock.TryLock(ctx, r.client, key, ttl)
	if rl == nil {
		return nil
	}
	return &lockerAdapter{inner: rl}
}

// LockKey implements Broker.LockKey.
func (r *RDB) LockKey(kind, topic string) string {
	return lockKey(kind, r.ns, topic)
}
