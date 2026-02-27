package server

import "strings"

const (
	prefixMsg         = "camellia_delay_queue_msg"
	prefixWaiting     = "camellia_delay_queue_waiting"
	prefixReady       = "camellia_delay_queue_ready"
	prefixAck         = "camellia_delay_queue_ack"
	prefixTopics      = "camellia_delay_queue_topics"
	prefixTopicsTmp   = "camellia_delay_queue_topics_tmp"
	prefixActiveTag   = "camellia_delay_queue_active_tag"
	prefixInactiveTag = "camellia_delay_queue_inactive_tag"
	prefixCheckLock   = "camellia_delay_queue_check_"
	prefixPublish     = "camellia_delay_queue_publish"

	lockSuffix = "~lock"
	separator  = "|"
)

// buildKey joins parts with the separator.
func buildKey(parts ...string) string {
	return strings.Join(parts, separator)
}

// hashTag wraps the namespace and topic into a Redis hash tag to ensure
// cluster slot co-location: {|namespace|topic|}
func hashTag(namespace, topic string) string {
	return "{" + separator + namespace + separator + topic + separator + "}"
}

// msgKey returns the Redis key for storing a message body.
// Format: camellia_delay_queue_msg|{namespace}|{topic}|{msgId}
func msgKey(namespace, topic, msgID string) string {
	return buildKey(prefixMsg, namespace, topic, msgID)
}

// waitingQueueKey returns the Redis ZSET key for the waiting queue.
// Uses hash tag for cluster slot co-location.
// Format: camellia_delay_queue_waiting|{|namespace|topic|}
func waitingQueueKey(namespace, topic string) string {
	return buildKey(prefixWaiting, hashTag(namespace, topic))
}

// readyQueueKey returns the Redis LIST key for the ready queue.
// Uses hash tag for cluster slot co-location.
// Format: camellia_delay_queue_ready|{|namespace|topic|}
func readyQueueKey(namespace, topic string) string {
	return buildKey(prefixReady, hashTag(namespace, topic))
}

// ackQueueKey returns the Redis ZSET key for the ack-pending queue.
// Uses hash tag for cluster slot co-location.
// Format: camellia_delay_queue_ack|{|namespace|topic|}
func ackQueueKey(namespace, topic string) string {
	return buildKey(prefixAck, hashTag(namespace, topic))
}

// topicsKey returns the Redis ZSET key for tracking active topics.
// Format: camellia_delay_queue_topics|{namespace}
func topicsKey(namespace string) string {
	return buildKey(prefixTopics, namespace)
}

// topicsTmpKey returns the Redis ZSET key for temporarily staging inactive topics.
// Format: camellia_delay_queue_topics_tmp|{namespace}
func topicsTmpKey(namespace string) string {
	return buildKey(prefixTopicsTmp, namespace)
}

// activeTagKey returns the Redis STRING key for marking topic activity.
// Format: camellia_delay_queue_active_tag|{namespace}|{topic}
func activeTagKey(namespace, topic string) string {
	return buildKey(prefixActiveTag, namespace, topic)
}

// inactiveTagKey returns the Redis STRING key for marking topic inactivity.
// Format: camellia_delay_queue_inactive_tag|{namespace}|{topic}
func inactiveTagKey(namespace, topic string) string {
	return buildKey(prefixInactiveTag, namespace, topic)
}

// lockKey returns the Redis STRING key for a distributed lock.
// Format: camellia_delay_queue_check_{kind}|{namespace}|{topic}|~lock
func lockKey(kind, namespace, topic string) string {
	return buildKey(prefixCheckLock+kind, namespace, topic, lockSuffix)
}

// publishChannel returns the Redis PubSub channel for ready message notifications.
// Format: camellia_delay_queue_publish|{namespace}
func publishChannel(namespace string) string {
	return buildKey(prefixPublish, namespace)
}
