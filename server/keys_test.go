package server

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMsgKey(t *testing.T) {
	key := msgKey("default", "topic1", "abc123")
	assert.Equal(t, "camellia_delay_queue_msg|default|topic1|abc123", key)
}

func TestWaitingQueueKey(t *testing.T) {
	key := waitingQueueKey("default", "topic1")
	assert.Equal(t, "camellia_delay_queue_waiting|{|default|topic1|}", key)
}

func TestReadyQueueKey(t *testing.T) {
	key := readyQueueKey("default", "topic1")
	assert.Equal(t, "camellia_delay_queue_ready|{|default|topic1|}", key)
}

func TestAckQueueKey(t *testing.T) {
	key := ackQueueKey("default", "topic1")
	assert.Equal(t, "camellia_delay_queue_ack|{|default|topic1|}", key)
}

func TestHashTagConsistency(t *testing.T) {
	// All three queue keys for the same topic should share the same hash tag.
	ns, topic := "ns1", "topicA"
	wTag := hashTag(ns, topic)
	assert.Contains(t, waitingQueueKey(ns, topic), wTag)
	assert.Contains(t, readyQueueKey(ns, topic), wTag)
	assert.Contains(t, ackQueueKey(ns, topic), wTag)
}

func TestTopicsKey(t *testing.T) {
	assert.Equal(t, "camellia_delay_queue_topics|default", topicsKey("default"))
}

func TestTopicsTmpKey(t *testing.T) {
	assert.Equal(t, "camellia_delay_queue_topics_tmp|default", topicsTmpKey("default"))
}

func TestActiveTagKey(t *testing.T) {
	assert.Equal(t, "camellia_delay_queue_active_tag|default|topic1", activeTagKey("default", "topic1"))
}

func TestInactiveTagKey(t *testing.T) {
	assert.Equal(t, "camellia_delay_queue_inactive_tag|default|topic1", inactiveTagKey("default", "topic1"))
}

func TestLockKey(t *testing.T) {
	key := lockKey("trigger", "default", "topic1")
	assert.Equal(t, "camellia_delay_queue_check_trigger|default|topic1|~lock", key)
}

func TestPublishChannel(t *testing.T) {
	assert.Equal(t, "camellia_delay_queue_publish|default", publishChannel("default"))
}
