package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/rockcookies/go-bolt/model"
	"github.com/rockcookies/go-bolt/testutil"
)

// ServerSuite tests the core delay queue server operations.
type ServerSuite struct {
	suite.Suite
	env *testutil.Env
	ctx context.Context
}

func TestServerSuite(t *testing.T) {
	suite.Run(t, new(ServerSuite))
}

func (s *ServerSuite) SetupTest() {
	s.env = testutil.SetupTestServer(s.T())
	s.ctx = context.Background()
}

// ===== SendMsg Tests =====

func (s *ServerSuite) TestSendMsg_Basic() {
	resp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		Msg:         "hello",
		DelayMillis: 5000,
		TTLMillis:   -1,
		MaxRetry:    -1,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	require.NotNil(s.T(), resp.DelayMsg)
	assert.Equal(s.T(), "topic1", resp.DelayMsg.Topic)
	assert.Equal(s.T(), "hello", resp.DelayMsg.Msg)
	assert.Equal(s.T(), model.StatusWaiting, resp.DelayMsg.Status)
	assert.NotEmpty(s.T(), resp.DelayMsg.MsgID)
	assert.Equal(s.T(), 0, resp.DelayMsg.Retry)
}

func (s *ServerSuite) TestSendMsg_ZeroDelay() {
	resp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		Msg:         "immediate",
		DelayMillis: 0,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.Equal(s.T(), model.StatusReady, resp.DelayMsg.Status)

	// Should be in the ready queue.
	assert.True(s.T(), s.env.Server.HasReadyMsg(s.ctx, "topic1"))
}

func (s *ServerSuite) TestSendMsg_SmallDelay() {
	resp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		Msg:         "quick",
		DelayMillis: 50, // <= 100ms threshold
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.Equal(s.T(), model.StatusReady, resp.DelayMsg.Status)
}

func (s *ServerSuite) TestSendMsg_Dedup_SameId() {
	req := &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "dedup-id",
		Msg:         "first",
		DelayMillis: 5000,
	}

	resp1 := s.env.Server.SendMsg(s.ctx, req)
	require.Equal(s.T(), model.CodeSuccess, resp1.Code)
	assert.Equal(s.T(), "first", resp1.DelayMsg.Msg)

	req2 := &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "dedup-id",
		Msg:         "second",
		DelayMillis: 5000,
	}
	resp2 := s.env.Server.SendMsg(s.ctx, req2)
	require.Equal(s.T(), model.CodeSuccess, resp2.Code)
	// Should return the first message (dedup).
	assert.Equal(s.T(), "first", resp2.DelayMsg.Msg)
}

func (s *ServerSuite) TestSendMsg_Dedup_OverrideEndLife() {
	// Send, pull, ack (puts it in CONSUME_OK = endLife).
	resp1 := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "override-id",
		Msg:         "first",
		DelayMillis: 0,
	})
	require.Equal(s.T(), model.CodeSuccess, resp1.Code)

	pullResp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{
		Topic: "topic1",
		Batch: 1,
	})
	require.Equal(s.T(), model.CodeSuccess, pullResp.Code)
	require.Len(s.T(), pullResp.DelayMsgList, 1)

	ackResp := s.env.Server.AckMsg(s.ctx, &model.AckRequest{
		Topic: "topic1",
		MsgID: "override-id",
		Ack:   true,
	})
	require.Equal(s.T(), model.CodeSuccess, ackResp.Code)

	// Now send again with the same msgId — should override.
	resp2 := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "override-id",
		Msg:         "second",
		DelayMillis: 0,
	})
	require.Equal(s.T(), model.CodeSuccess, resp2.Code)
	assert.Equal(s.T(), "second", resp2.DelayMsg.Msg)
}

func (s *ServerSuite) TestSendMsg_CustomMsgId() {
	resp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "custom-id-123",
		Msg:         "hello",
		DelayMillis: 0,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.Equal(s.T(), "custom-id-123", resp.DelayMsg.MsgID)
}

func (s *ServerSuite) TestSendMsg_AutoMsgId() {
	resp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		Msg:         "hello",
		DelayMillis: 0,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	// Auto-generated UUID without dashes: 32 hex chars.
	assert.Len(s.T(), resp.DelayMsg.MsgID, 32)
}

func (s *ServerSuite) TestSendMsg_DefaultTTL() {
	resp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		Msg:         "hello",
		DelayMillis: 1000,
		TTLMillis:   -1,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	expectedExpire := resp.DelayMsg.TriggerTime + s.env.Config.TTLMillis
	assert.Equal(s.T(), expectedExpire, resp.DelayMsg.ExpireTime)
}

func (s *ServerSuite) TestSendMsg_DefaultMaxRetry() {
	resp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		Msg:         "hello",
		DelayMillis: 0,
		MaxRetry:    -1,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.Equal(s.T(), s.env.Config.MaxRetry, resp.DelayMsg.MaxRetry)
}

func (s *ServerSuite) TestSendMsg_ParamValidation() {
	tests := []struct {
		name string
		req  *model.SendRequest
	}{
		{"empty topic", &model.SendRequest{Msg: "hello"}},
		{"empty msg", &model.SendRequest{Topic: "topic1"}},
		{"both empty", &model.SendRequest{}},
	}

	for _, tt := range tests {
		s.T().Run(tt.name, func(t *testing.T) {
			resp := s.env.Server.SendMsg(s.ctx, tt.req)
			assert.Equal(t, model.CodeParamWrong, resp.Code)
		})
	}
}

func (s *ServerSuite) TestSendMsg_TopicRegistered() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		Msg:         "hello",
		DelayMillis: 0,
	})

	// Check that the topic is registered in the topics ZSET.
	members, err := s.env.Client.ZRange(s.ctx, "camellia_delay_queue_topics|default", 0, -1).Result()
	require.NoError(s.T(), err)
	assert.Contains(s.T(), members, "topic1")
}

// ===== PullMsg Tests =====

func (s *ServerSuite) TestPullMsg_Basic() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "msg1",
		Msg:         "hello",
		DelayMillis: 0,
	})

	resp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{
		Topic: "topic1",
		Batch: 1,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	require.Len(s.T(), resp.DelayMsgList, 1)
	assert.Equal(s.T(), "msg1", resp.DelayMsgList[0].MsgID)
	assert.Equal(s.T(), model.StatusConsuming, resp.DelayMsgList[0].Status)
	assert.Equal(s.T(), 1, resp.DelayMsgList[0].Retry)
}

func (s *ServerSuite) TestPullMsg_Empty() {
	resp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{
		Topic: "topic1",
		Batch: 1,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.Empty(s.T(), resp.DelayMsgList)
}

func (s *ServerSuite) TestPullMsg_Batch() {
	for i := range 5 {
		s.env.Server.SendMsg(s.ctx, &model.SendRequest{
			Topic:       "topic1",
			MsgID:       "msg" + string(rune('0'+i)),
			Msg:         "hello",
			DelayMillis: 0,
		})
	}

	resp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{
		Topic: "topic1",
		Batch: 3,
	})

	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.Len(s.T(), resp.DelayMsgList, 3)
}

func (s *ServerSuite) TestPullMsg_StatusTransition() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "msg1",
		Msg:         "hello",
		DelayMillis: 0,
	})

	resp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})
	require.Len(s.T(), resp.DelayMsgList, 1)
	assert.Equal(s.T(), model.StatusConsuming, resp.DelayMsgList[0].Status)

	// Verify via GetMsg too.
	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "topic1", MsgID: "msg1"})
	require.Equal(s.T(), model.CodeSuccess, getResp.Code)
	assert.Equal(s.T(), model.StatusConsuming, getResp.DelayMsg.Status)
}

func (s *ServerSuite) TestPullMsg_AckQueueEntry() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "msg1",
		Msg:         "hello",
		DelayMillis: 0,
	})

	s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1, AckTimeoutMillis: 5000})

	// msg1 should be in the ack queue.
	score, err := s.env.Client.ZScore(s.ctx, "camellia_delay_queue_ack|{|default|topic1|}", "msg1").Result()
	require.NoError(s.T(), err)
	// Score should be approximately now + 5000.
	assert.InDelta(s.T(), float64(time.Now().UnixMilli()+5000), score, 2000)
}

func (s *ServerSuite) TestPullMsg_RetryIncrement() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "msg1",
		Msg:         "hello",
		DelayMillis: 0,
	})

	// First pull: retry=1.
	resp1 := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})
	require.Len(s.T(), resp1.DelayMsgList, 1)
	assert.Equal(s.T(), 1, resp1.DelayMsgList[0].Retry)

	// Nack to put it back.
	s.env.Server.AckMsg(s.ctx, &model.AckRequest{Topic: "topic1", MsgID: "msg1", Ack: false})

	// Second pull: retry=2.
	resp2 := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})
	require.Len(s.T(), resp2.DelayMsgList, 1)
	assert.Equal(s.T(), 2, resp2.DelayMsgList[0].Retry)
}

func (s *ServerSuite) TestPullMsg_SkipExpiredMsg() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "msg1",
		Msg:         "hello",
		DelayMillis: 0,
		TTLMillis:   1, // 1ms TTL = immediately expired.
	})

	// Wait for the message to expire.
	time.Sleep(10 * time.Millisecond)

	resp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})
	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.Empty(s.T(), resp.DelayMsgList)
}

func (s *ServerSuite) TestPullMsg_RetryExhausted() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic:       "topic1",
		MsgID:       "msg1",
		Msg:         "hello",
		DelayMillis: 0,
		MaxRetry:    1,
	})

	// First pull: retry 0→1, 0>=1 false → consume OK.
	resp1 := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})
	require.Len(s.T(), resp1.DelayMsgList, 1)
	assert.Equal(s.T(), 1, resp1.DelayMsgList[0].Retry)

	// Nack.
	s.env.Server.AckMsg(s.ctx, &model.AckRequest{Topic: "topic1", MsgID: "msg1", Ack: false})

	// Second pull: retry=1 >= maxRetry=1 → RETRY_EXHAUST.
	resp2 := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})
	assert.Empty(s.T(), resp2.DelayMsgList)

	// Verify final status.
	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "topic1", MsgID: "msg1"})
	require.Equal(s.T(), model.CodeSuccess, getResp.Code)
	assert.Equal(s.T(), model.StatusRetryExhaust, getResp.DelayMsg.Status)
}

func (s *ServerSuite) TestPullMsg_ParamValidation() {
	resp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: ""})
	assert.Equal(s.T(), model.CodeParamWrong, resp.Code)
}

// ===== AckMsg Tests =====

func (s *ServerSuite) TestAckMsg_Success() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello", DelayMillis: 0,
	})
	s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})

	resp := s.env.Server.AckMsg(s.ctx, &model.AckRequest{
		Topic: "topic1", MsgID: "msg1", Ack: true,
	})
	require.Equal(s.T(), model.CodeSuccess, resp.Code)

	// Verify status.
	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "topic1", MsgID: "msg1"})
	require.Equal(s.T(), model.CodeSuccess, getResp.Code)
	assert.Equal(s.T(), model.StatusConsumeOK, getResp.DelayMsg.Status)
}

func (s *ServerSuite) TestAckMsg_Fail_Retry() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello", DelayMillis: 0,
	})
	s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})

	resp := s.env.Server.AckMsg(s.ctx, &model.AckRequest{
		Topic: "topic1", MsgID: "msg1", Ack: false,
	})
	require.Equal(s.T(), model.CodeSuccess, resp.Code)

	// Message should be back in ready queue.
	assert.True(s.T(), s.env.Server.HasReadyMsg(s.ctx, "topic1"))
}

func (s *ServerSuite) TestAckMsg_NotExists() {
	resp := s.env.Server.AckMsg(s.ctx, &model.AckRequest{
		Topic: "topic1", MsgID: "nonexistent", Ack: true,
	})
	assert.Equal(s.T(), model.CodeNotExists, resp.Code)
}

func (s *ServerSuite) TestAckMsg_ParamValidation() {
	tests := []struct {
		name string
		req  *model.AckRequest
	}{
		{"empty topic", &model.AckRequest{MsgID: "msg1", Ack: true}},
		{"empty msgId", &model.AckRequest{Topic: "topic1", Ack: true}},
	}
	for _, tt := range tests {
		s.T().Run(tt.name, func(t *testing.T) {
			resp := s.env.Server.AckMsg(s.ctx, tt.req)
			assert.Equal(t, model.CodeParamWrong, resp.Code)
		})
	}
}

// ===== DeleteMsg Tests =====

func (s *ServerSuite) TestDeleteMsg_Basic() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello", DelayMillis: 0,
	})

	resp := s.env.Server.DeleteMsg(s.ctx, &model.DeleteRequest{
		Topic: "topic1", MsgID: "msg1",
	})
	require.Equal(s.T(), model.CodeSuccess, resp.Code)

	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "topic1", MsgID: "msg1"})
	require.Equal(s.T(), model.CodeSuccess, getResp.Code)
	assert.Equal(s.T(), model.StatusDelete, getResp.DelayMsg.Status)
}

func (s *ServerSuite) TestDeleteMsg_Release() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello", DelayMillis: 5000,
	})

	resp := s.env.Server.DeleteMsg(s.ctx, &model.DeleteRequest{
		Topic: "topic1", MsgID: "msg1", HardDelete: true,
	})
	require.Equal(s.T(), model.CodeSuccess, resp.Code)

	// Message key should be gone.
	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "topic1", MsgID: "msg1"})
	assert.Equal(s.T(), model.CodeNotExists, getResp.Code)
}

func (s *ServerSuite) TestDeleteMsg_FromReady() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello", DelayMillis: 0,
	})

	resp := s.env.Server.DeleteMsg(s.ctx, &model.DeleteRequest{
		Topic: "topic1", MsgID: "msg1", HardDelete: true,
	})
	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.False(s.T(), s.env.Server.HasReadyMsg(s.ctx, "topic1"))
}

func (s *ServerSuite) TestDeleteMsg_NotExists() {
	resp := s.env.Server.DeleteMsg(s.ctx, &model.DeleteRequest{
		Topic: "topic1", MsgID: "nonexistent",
	})
	assert.Equal(s.T(), model.CodeNotExists, resp.Code)
}

func (s *ServerSuite) TestDeleteMsg_ParamValidation() {
	resp := s.env.Server.DeleteMsg(s.ctx, &model.DeleteRequest{Topic: ""})
	assert.Equal(s.T(), model.CodeParamWrong, resp.Code)
}

// ===== GetMsg Tests =====

func (s *ServerSuite) TestGetMsg_Basic() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello world", DelayMillis: 0,
	})

	resp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "topic1", MsgID: "msg1"})
	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	require.NotNil(s.T(), resp.DelayMsg)
	assert.Equal(s.T(), "hello world", resp.DelayMsg.Msg)
}

func (s *ServerSuite) TestGetMsg_NotExists() {
	resp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "topic1", MsgID: "nope"})
	assert.Equal(s.T(), model.CodeNotExists, resp.Code)
}

func (s *ServerSuite) TestGetMsg_AfterAck() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello", DelayMillis: 0,
	})
	s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topic1", Batch: 1})
	s.env.Server.AckMsg(s.ctx, &model.AckRequest{Topic: "topic1", MsgID: "msg1", Ack: true})

	resp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "topic1", MsgID: "msg1"})
	require.Equal(s.T(), model.CodeSuccess, resp.Code)
	assert.Equal(s.T(), model.StatusConsumeOK, resp.DelayMsg.Status)
}

func (s *ServerSuite) TestGetMsg_ParamValidation() {
	resp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: ""})
	assert.Equal(s.T(), model.CodeParamWrong, resp.Code)
}
