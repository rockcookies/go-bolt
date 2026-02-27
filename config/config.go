package config

import "runtime"

// Config holds all configuration for the delay queue server.
type Config struct {
	// Namespace isolates Redis keys for multi-tenant deployments.
	Namespace string

	// TTLMillis is the default message TTL after trigger time (ms).
	TTLMillis int64

	// MaxRetry is the default max consumption retries.
	MaxRetry int

	// EndLifeMsgExpireMillis is how long to keep end-of-life messages in Redis (ms).
	EndLifeMsgExpireMillis int64

	// AckTimeoutMillis is the default ack timeout per consumption (ms).
	AckTimeoutMillis int64

	// MsgScheduleMillis is the polling interval for trigger/timeout checking (ms).
	MsgScheduleMillis int64

	// CheckTriggerBatchSize is the max number of messages processed per check trigger cycle.
	CheckTriggerBatchSize int64

	// TopicScheduleSeconds is the topic activity check interval (seconds).
	TopicScheduleSeconds int64

	// TopicActiveTagTimeoutMillis is the topic inactivity threshold (ms).
	TopicActiveTagTimeoutMillis int64

	// MonitorIntervalSeconds is the monitoring data refresh interval (seconds).
	MonitorIntervalSeconds int64

	// LongPollingTimeoutMillis is the default long polling timeout (ms).
	LongPollingTimeoutMillis int64

	// LongPollingTaskQueueSize is the long polling task queue capacity per topic.
	LongPollingTaskQueueSize int

	// ScheduleWorkers is the number of concurrent workers for scheduled tasks.
	ScheduleWorkers int

	// TriggerGraceMillis is the grace period (ms) added to "now" when checking trigger times.
	// Messages within this window are considered due and moved to the ready queue.
	TriggerGraceMillis int64

	// DirectReadyThresholdMillis is the delay threshold (ms) below which a message is placed
	// directly in the ready queue instead of the waiting queue on send.
	DirectReadyThresholdMillis int64

	// NormalMsgTTLMultiplier is the multiplier applied to EndLifeMsgExpireMillis when
	// computing the normal-lifecycle message TTL in Redis.
	NormalMsgTTLMultiplier int64

	// CheckExpireBatchSize is the batch size used when scanning the ready queue for
	// expired messages in CheckExpireMsg.
	CheckExpireBatchSize int64

	// ActiveCacheTTLSeconds is the local in-process cache TTL for topic activity (seconds).
	// Reduces redundant Redis writes when marking a topic active.
	ActiveCacheTTLSeconds int64

	// ReadyEventFlushMillis is the interval (ms) at which batched ready-event
	// notifications are flushed via Redis PubSub.
	ReadyEventFlushMillis int64

	// ShutdownTimeoutSeconds is the graceful shutdown timeout (seconds).
	// After this duration the process exits even if background goroutines are still running.
	ShutdownTimeoutSeconds int64
}

// DefaultConfig returns a Config with sensible defaults matching the Java version.
func DefaultConfig() *Config {
	cpus := runtime.NumCPU()
	return &Config{
		Namespace:                   "default",
		TTLMillis:                   3_600_000,
		MaxRetry:                    10,
		EndLifeMsgExpireMillis:      300_000,
		AckTimeoutMillis:            30_000,
		MsgScheduleMillis:           100,
		CheckTriggerBatchSize:       100,
		TopicScheduleSeconds:        600,
		TopicActiveTagTimeoutMillis: 1_800_000,
		MonitorIntervalSeconds:      60,
		LongPollingTimeoutMillis:    10_000,
		LongPollingTaskQueueSize:    100_000,
		ScheduleWorkers:             cpus * 4,
		TriggerGraceMillis:          100,
		DirectReadyThresholdMillis:  100,
		NormalMsgTTLMultiplier:      3,
		CheckExpireBatchSize:        100,
		ActiveCacheTTLSeconds:       30,
		ReadyEventFlushMillis:       100,
		ShutdownTimeoutSeconds:      8,
	}
}
