package server_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/rockcookies/go-bolt/model"
	"github.com/rockcookies/go-bolt/server"
	"github.com/rockcookies/go-bolt/testutil"
)

// SchedulerSuite tests the background scheduling tasks.
type SchedulerSuite struct {
	suite.Suite
	env       *testutil.Env
	ctx       context.Context
	scheduler *server.Scheduler
}

func TestSchedulerSuite(t *testing.T) {
	suite.Run(t, new(SchedulerSuite))
}

func (s *SchedulerSuite) SetupTest() {
	s.env = testutil.SetupTestServer(s.T())
	s.ctx = context.Background()
	s.scheduler = server.NewScheduler(s.env.Server)
}

// seedMsg creates a message in Redis with the given parameters.
func (s *SchedulerSuite) seedMsg(topic, msgID string, msg *model.DelayMsg) {
	ns := s.env.Config.Namespace
	data, err := json.Marshal(msg)
	require.NoError(s.T(), err)
	s.env.Client.Set(s.ctx, "camellia_delay_queue_msg|"+ns+"|"+topic+"|"+msgID, string(data), time.Hour)
}

func (s *SchedulerSuite) TestCheckTrigger_MovesToReady() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	msgID := "trigger-msg"
	now := time.Now().UnixMilli()

	msg := &model.DelayMsg{
		Topic: topic, MsgID: msgID, Msg: "hello",
		ProduceTime: now - 1000, TriggerTime: now - 500,
		ExpireTime: now + 3_600_000, MaxRetry: 10, Status: model.StatusWaiting,
	}
	s.seedMsg(topic, msgID, msg)
	s.env.Client.ZAdd(s.ctx, "camellia_delay_queue_waiting|{|"+ns+"|"+topic+"|}",
		redis.Z{Score: float64(msg.TriggerTime), Member: msgID})

	s.scheduler.CheckTriggerMsg(s.ctx, topic)

	assert.True(s.T(), s.env.Server.HasReadyMsg(s.ctx, topic))
	_, err := s.env.Client.ZScore(s.ctx, "camellia_delay_queue_waiting|{|"+ns+"|"+topic+"|}",
		msgID).Result()
	assert.Error(s.T(), err)
}

func (s *SchedulerSuite) TestCheckTrigger_SkipsFuture() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	msgID := "future-msg"
	now := time.Now().UnixMilli()

	msg := &model.DelayMsg{
		Topic: topic, MsgID: msgID, Msg: "hello",
		ProduceTime: now, TriggerTime: now + 60_000,
		ExpireTime: now + 3_600_000, MaxRetry: 10, Status: model.StatusWaiting,
	}
	s.seedMsg(topic, msgID, msg)
	s.env.Client.ZAdd(s.ctx, "camellia_delay_queue_waiting|{|"+ns+"|"+topic+"|}",
		redis.Z{Score: float64(msg.TriggerTime), Member: msgID})

	s.scheduler.CheckTriggerMsg(s.ctx, topic)

	_, err := s.env.Client.ZScore(s.ctx, "camellia_delay_queue_waiting|{|"+ns+"|"+topic+"|}",
		msgID).Result()
	assert.NoError(s.T(), err)
	assert.False(s.T(), s.env.Server.HasReadyMsg(s.ctx, topic))
}

func (s *SchedulerSuite) TestCheckTrigger_BatchProcessing() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	now := time.Now().UnixMilli()
	count := 150

	wKey := "camellia_delay_queue_waiting|{|" + ns + "|" + topic + "|}"
	rKey := "camellia_delay_queue_ready|{|" + ns + "|" + topic + "|}"

	for i := range count {
		msgID := "batch-" + strconv.Itoa(i)
		msg := &model.DelayMsg{
			Topic: topic, MsgID: msgID, Msg: "hello",
			ProduceTime: now - 1000, TriggerTime: now - 500,
			ExpireTime: now + 3_600_000, MaxRetry: 10, Status: model.StatusWaiting,
		}
		s.seedMsg(topic, msgID, msg)
		s.env.Client.ZAdd(s.ctx, wKey, redis.Z{Score: float64(msg.TriggerTime), Member: msgID})
	}

	s.scheduler.CheckTriggerMsg(s.ctx, topic)

	length, err := s.env.Client.LLen(s.ctx, rKey).Result()
	require.NoError(s.T(), err)
	assert.Equal(s.T(), int64(count), length)

	wLen, _ := s.env.Client.ZCard(s.ctx, wKey).Result()
	assert.Zero(s.T(), wLen)
}

func (s *SchedulerSuite) TestCheckTrigger_SkipsEndLifeMsg() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	msgID := "expired-msg"
	now := time.Now().UnixMilli()

	msg := &model.DelayMsg{
		Topic: topic, MsgID: msgID, Msg: "hello",
		ProduceTime: now - 10000, TriggerTime: now - 5000,
		ExpireTime: now - 1000, MaxRetry: 10, Status: model.StatusWaiting,
	}
	s.seedMsg(topic, msgID, msg)
	s.env.Client.ZAdd(s.ctx, "camellia_delay_queue_waiting|{|"+ns+"|"+topic+"|}",
		redis.Z{Score: float64(msg.TriggerTime), Member: msgID})

	s.scheduler.CheckTriggerMsg(s.ctx, topic)

	assert.False(s.T(), s.env.Server.HasReadyMsg(s.ctx, topic))
	_, err := s.env.Client.ZScore(s.ctx, "camellia_delay_queue_waiting|{|"+ns+"|"+topic+"|}",
		msgID).Result()
	assert.Error(s.T(), err)
}

func (s *SchedulerSuite) TestCheckTimeout_MovesBackToReady() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	msgID := "timeout-msg"
	now := time.Now().UnixMilli()

	msg := &model.DelayMsg{
		Topic: topic, MsgID: msgID, Msg: "hello",
		ProduceTime: now - 5000, TriggerTime: now - 4000,
		ExpireTime: now + 3_600_000, MaxRetry: 10, Retry: 1, Status: model.StatusConsuming,
	}
	s.seedMsg(topic, msgID, msg)
	s.env.Client.ZAdd(s.ctx, "camellia_delay_queue_ack|{|"+ns+"|"+topic+"|}",
		redis.Z{Score: float64(now - 1000), Member: msgID})

	s.scheduler.CheckTimeoutMsg(s.ctx, topic)

	assert.True(s.T(), s.env.Server.HasReadyMsg(s.ctx, topic))
	_, err := s.env.Client.ZScore(s.ctx, "camellia_delay_queue_ack|{|"+ns+"|"+topic+"|}",
		msgID).Result()
	assert.Error(s.T(), err)
}

func (s *SchedulerSuite) TestCheckTimeout_SkipsFuture() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	msgID := "future-ack"
	now := time.Now().UnixMilli()

	msg := &model.DelayMsg{
		Topic: topic, MsgID: msgID, Msg: "hello",
		ProduceTime: now, TriggerTime: now,
		ExpireTime: now + 3_600_000, MaxRetry: 10, Retry: 1, Status: model.StatusConsuming,
	}
	s.seedMsg(topic, msgID, msg)
	s.env.Client.ZAdd(s.ctx, "camellia_delay_queue_ack|{|"+ns+"|"+topic+"|}",
		redis.Z{Score: float64(now + 60000), Member: msgID})

	s.scheduler.CheckTimeoutMsg(s.ctx, topic)

	assert.False(s.T(), s.env.Server.HasReadyMsg(s.ctx, topic))
	_, err := s.env.Client.ZScore(s.ctx, "camellia_delay_queue_ack|{|"+ns+"|"+topic+"|}",
		msgID).Result()
	assert.NoError(s.T(), err)
}

func (s *SchedulerSuite) TestCheckTimeout_EndLifeMsg() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	msgID := "expired-ack"
	now := time.Now().UnixMilli()

	msg := &model.DelayMsg{
		Topic: topic, MsgID: msgID, Msg: "hello",
		ProduceTime: now - 10000, TriggerTime: now - 5000,
		ExpireTime: now - 1000, MaxRetry: 10, Retry: 1, Status: model.StatusConsuming,
	}
	s.seedMsg(topic, msgID, msg)
	s.env.Client.ZAdd(s.ctx, "camellia_delay_queue_ack|{|"+ns+"|"+topic+"|}",
		redis.Z{Score: float64(now - 1000), Member: msgID})

	s.scheduler.CheckTimeoutMsg(s.ctx, topic)

	assert.False(s.T(), s.env.Server.HasReadyMsg(s.ctx, topic))
	_, err := s.env.Client.ZScore(s.ctx, "camellia_delay_queue_ack|{|"+ns+"|"+topic+"|}",
		msgID).Result()
	assert.Error(s.T(), err)
}

func (s *SchedulerSuite) TestCheckExpire_RemovesFromReady() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	msgID := "expired-ready"
	now := time.Now().UnixMilli()

	msg := &model.DelayMsg{
		Topic: topic, MsgID: msgID, Msg: "hello",
		ProduceTime: now - 10000, TriggerTime: now - 5000,
		ExpireTime: now - 1000, MaxRetry: 10, Status: model.StatusReady,
	}
	s.seedMsg(topic, msgID, msg)
	s.env.Client.LPush(s.ctx, "camellia_delay_queue_ready|{|"+ns+"|"+topic+"|}", msgID)

	s.scheduler.CheckExpireMsg(s.ctx, topic)

	assert.False(s.T(), s.env.Server.HasReadyMsg(s.ctx, topic))
}

func (s *SchedulerSuite) TestCheckExpire_KeepsAliveMsg() {
	ns := s.env.Config.Namespace
	topic := "topic1"
	msgID := "alive-ready"
	now := time.Now().UnixMilli()

	msg := &model.DelayMsg{
		Topic: topic, MsgID: msgID, Msg: "hello",
		ProduceTime: now, TriggerTime: now,
		ExpireTime: now + 3_600_000, MaxRetry: 10, Status: model.StatusReady,
	}
	s.seedMsg(topic, msgID, msg)
	s.env.Client.LPush(s.ctx, "camellia_delay_queue_ready|{|"+ns+"|"+topic+"|}", msgID)

	s.scheduler.CheckExpireMsg(s.ctx, topic)

	assert.True(s.T(), s.env.Server.HasReadyMsg(s.ctx, topic))
}

func (s *SchedulerSuite) TestCheckActive_InactiveTopic() {
	ns := s.env.Config.Namespace
	topic := "inactive-topic"
	tKey := "camellia_delay_queue_topics|" + ns
	tTmpKey := "camellia_delay_queue_topics_tmp|" + ns
	now := time.Now().UnixMilli()

	s.env.Client.ZAdd(s.ctx, tKey,
		redis.Z{Score: float64(now - 99999999), Member: topic})

	// First pass: move from topics to topics_tmp.
	s.scheduler.CheckActive(s.ctx, topic)

	members, _ := s.env.Client.ZRange(s.ctx, tKey, 0, -1).Result()
	assert.NotContains(s.T(), members, topic)
	tmpMembers, _ := s.env.Client.ZRange(s.ctx, tTmpKey, 0, -1).Result()
	assert.Contains(s.T(), tmpMembers, topic)

	// Release lock for second pass (but keep inactive tag — it signals second pass).
	s.env.Client.Del(s.ctx, "camellia_delay_queue_check_active|"+ns+"|"+topic+"|~lock")

	// Second pass: inactive tag exists → fully remove from topics_tmp.
	s.scheduler.CheckActive(s.ctx, topic)

	tmpMembers2, _ := s.env.Client.ZRange(s.ctx, tTmpKey, 0, -1).Result()
	assert.NotContains(s.T(), tmpMembers2, topic)
}

func (s *SchedulerSuite) TestCheckActive_ActiveTopic() {
	ns := s.env.Config.Namespace
	topic := "active-topic"
	now := time.Now().UnixMilli()

	s.env.Client.Set(s.ctx, "camellia_delay_queue_active_tag|"+ns+"|"+topic,
		strconv.FormatInt(now, 10), time.Hour)
	s.env.Client.ZAdd(s.ctx, "camellia_delay_queue_topics|"+ns,
		redis.Z{Score: float64(now), Member: topic})

	s.scheduler.CheckActive(s.ctx, topic)

	members, _ := s.env.Client.ZRange(s.ctx, "camellia_delay_queue_topics|"+ns, 0, -1).Result()
	assert.Contains(s.T(), members, topic)
}
