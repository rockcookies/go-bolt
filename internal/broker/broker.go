// Package broker defines the persistence contract used by go-bolt components.
//
// All Redis access goes through this interface so that components can be
// tested with a mock and replaced with a different storage backend in future.
package broker

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Locker represents a held distributed lock that can be released.
type Locker interface {
	Unlock(ctx context.Context)
}

// Broker is the storage-layer interface for the delay queue.
//
// All topic-level operations accept only the topic name; the implementation
// is responsible for building the correct Redis key (including the namespace).
// Operations that require cross-topic or namespace-level access (such as
// GetAllTopics) operate implicitly on the configured namespace.
type Broker interface {
	// --- Message body (STRING keys) ------------------------------------

	// SaveMsgNX stores a message using SET NX PX (deduplication guard).
	// Returns (true, nil) if the key was set, (false, nil) if already present.
	SaveMsgNX(ctx context.Context, topic, msgID, data string, ttl time.Duration) (bool, error)

	// SaveMsg unconditionally writes (or overwrites) the message body.
	SaveMsg(ctx context.Context, topic, msgID, data string, ttl time.Duration) error

	// GetMsg retrieves the raw JSON for a single message.
	// Returns ("", nil) when the key does not exist.
	GetMsg(ctx context.Context, topic, msgID string) (string, error)

	// GetMsgMulti performs a batch GET for the given msgIDs within a topic.
	// The result slice has the same length as msgIDs; nil entries mean the key
	// was absent in Redis (expired or never stored).
	GetMsgMulti(ctx context.Context, topic string, msgIDs []string) ([]interface{}, error)

	// DeleteMsg hard-deletes the message body key.
	DeleteMsg(ctx context.Context, topic, msgID string) error

	// --- Waiting queue (ZSET, score = triggerTime ms) ------------------

	// EnqueueWaiting adds a message to the waiting queue with its trigger time as score.
	EnqueueWaiting(ctx context.Context, topic, msgID string, triggerTime int64) error

	// GetDueWaiting returns up to limit message IDs whose trigger time ≤ maxScore.
	GetDueWaiting(ctx context.Context, topic string, maxScore, limit int64) ([]string, error)

	// RemoveFromWaiting removes the given member IDs from the waiting ZSET.
	RemoveFromWaiting(ctx context.Context, topic string, msgIDs ...interface{}) error

	// WaitingQueueLen returns the cardinality of the waiting ZSET.
	WaitingQueueLen(ctx context.Context, topic string) (int64, error)

	// --- Ready queue (LIST, LIFO) --------------------------------------

	// EnqueueReady prepends one or more message IDs to the ready LIST.
	EnqueueReady(ctx context.Context, topic string, msgIDs ...interface{}) error

	// PullFromReady atomically moves one msgID from the ready LIST into the ack ZSET
	// and returns that msgID. Returns ("", nil) when the ready queue is empty.
	PullFromReady(ctx context.Context, topic string, ackDeadline int64) (string, error)

	// RemoveFromReady removes the first occurrence of msgID from the ready LIST.
	RemoveFromReady(ctx context.Context, topic, msgID string) error

	// ReadyQueueLen returns the length of the ready LIST.
	ReadyQueueLen(ctx context.Context, topic string) (int64, error)

	// GetReadyMsgIDs returns a slice of msgIDs from the ready LIST in the given range.
	GetReadyMsgIDs(ctx context.Context, topic string, offset, count int64) ([]string, error)

	// --- Ack queue (ZSET, score = ackDeadline ms) ----------------------

	// GetDueAck returns up to limit message IDs whose ack deadline ≤ maxScore.
	GetDueAck(ctx context.Context, topic string, maxScore, limit int64) ([]string, error)

	// RemoveFromAck removes the given member IDs from the ack ZSET.
	RemoveFromAck(ctx context.Context, topic string, msgIDs ...interface{}) error

	// AckQueueLen returns the cardinality of the ack ZSET.
	AckQueueLen(ctx context.Context, topic string) (int64, error)

	// --- Atomic moves (Lua scripts) -----------------------------------

	// MoveWaitingToReady atomically removes msgIDs from the waiting ZSET
	// and prepends them to the ready LIST.
	MoveWaitingToReady(ctx context.Context, topic string, msgIDs []string) error

	// MoveAckToReady atomically removes msgIDs from the ack ZSET
	// and prepends them to the ready LIST.
	MoveAckToReady(ctx context.Context, topic string, msgIDs []string) error

	// --- Topic registry (namespace-scoped ZSETs) ----------------------

	// GetAllTopics returns the union of the primary topics ZSET and the
	// temporary (inactive-pending) ZSET, deduplicated.
	GetAllTopics(ctx context.Context) ([]string, error)

	// RegisterTopic adds (or updates the score of) a topic in the primary topics ZSET.
	RegisterTopic(ctx context.Context, topic string, score float64) error

	// GetTopicScore returns the score of a topic within a ZSET bucket ("topics" or "topics_tmp").
	// Returns redis.Nil error when the topic is not a member.
	GetTopicScore(ctx context.Context, bucket, topic string) (float64, error)

	// AddTopicToTmp adds a topic to the inactive-pending ZSET (topics_tmp).
	AddTopicToTmp(ctx context.Context, topic string, score float64) error

	// RemoveTopicFromPrimary removes a topic from the primary topics ZSET.
	RemoveTopicFromPrimary(ctx context.Context, topic string) error

	// RemoveTopicFromTmp removes a topic from the topics_tmp ZSET.
	RemoveTopicFromTmp(ctx context.Context, topic string) error

	// --- Activity / inactivity tags -----------------------------------

	// SetActiveTag records the current timestamp as the topic's activity marker.
	SetActiveTag(ctx context.Context, topic, timestamp string, ttl time.Duration) error

	// GetActiveTag returns the stored timestamp for the topic. Returns ("", nil) if absent.
	GetActiveTag(ctx context.Context, topic string) (string, error)

	// SetInactiveTag marks a topic as inactive (first phase of two-phase eviction).
	SetInactiveTag(ctx context.Context, topic string, ttl time.Duration) error

	// GetInactiveTag probes whether the inactive tag exists.
	// Returns a non-nil error (redis.Nil) when absent.
	GetInactiveTag(ctx context.Context, topic string) error

	// Del deletes one or more Redis keys.
	Del(ctx context.Context, keys ...string) error

	// --- Distributed locking ------------------------------------------

	// TryLock attempts to acquire a distributed lock on the given key with the given TTL.
	// Returns a non-nil Locker if the lock was acquired, or nil if already held.
	TryLock(ctx context.Context, key string, ttl time.Duration) Locker

	// LockKey builds the Redis key used for a scheduler distributed lock.
	// kind is one of "trigger", "timeout", "expire", "active".
	LockKey(kind, topic string) string

	// --- PubSub -------------------------------------------------------

	// PublishReadyEvent sends a ready-event notification for the given topic
	// to the namespace's publish channel.
	PublishReadyEvent(ctx context.Context, topic string) error

	// Subscribe returns a *redis.PubSub subscribed to the namespace's ready-event channel.
	Subscribe(ctx context.Context) *redis.PubSub

	// --- Miscellaneous ------------------------------------------------

	// Namespace returns the configured namespace prefix.
	Namespace() string

	// Close releases any held resources.
	Close() error
}
