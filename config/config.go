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
	}
}
