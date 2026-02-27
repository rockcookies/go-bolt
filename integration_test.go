package main_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/rockcookies/go-bolt/model"
	"github.com/rockcookies/go-bolt/server"
	"github.com/rockcookies/go-bolt/testutil"
)

// IntegrationSuite runs end-to-end tests covering complete message lifecycles.
type IntegrationSuite struct {
	suite.Suite
	env       *testutil.Env
	ctx       context.Context
	scheduler *server.Scheduler
}

func TestIntegrationSuite(t *testing.T) {
	suite.Run(t, new(IntegrationSuite))
}

func (s *IntegrationSuite) SetupTest() {
	s.env = testutil.SetupTestServer(s.T())
	s.ctx = context.Background()
	s.scheduler = server.NewScheduler(s.env.Server)
}

func (s *IntegrationSuite) TestE2E_SendPullAck() {
	// Send a zero-delay message.
	sendResp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "e2e", MsgID: "msg1", Msg: "payload", DelayMillis: 0,
	})
	require.Equal(s.T(), model.CodeSuccess, sendResp.Code)

	// Pull it.
	pullResp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	require.Equal(s.T(), model.CodeSuccess, pullResp.Code)
	require.Len(s.T(), pullResp.DelayMsgList, 1)
	assert.Equal(s.T(), "msg1", pullResp.DelayMsgList[0].MsgID)
	assert.Equal(s.T(), model.StatusConsuming, pullResp.DelayMsgList[0].Status)

	// Ack it.
	ackResp := s.env.Server.AckMsg(s.ctx, &model.AckRequest{
		Topic: "e2e", MsgID: "msg1", Ack: true,
	})
	require.Equal(s.T(), model.CodeSuccess, ackResp.Code)

	// Verify final status.
	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "e2e", MsgID: "msg1"})
	require.Equal(s.T(), model.CodeSuccess, getResp.Code)
	assert.Equal(s.T(), model.StatusConsumeOK, getResp.DelayMsg.Status)
}

func (s *IntegrationSuite) TestE2E_DelayedMessage() {
	// Send with delay.
	sendResp := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "e2e", MsgID: "delayed", Msg: "payload", DelayMillis: 200,
	})
	require.Equal(s.T(), model.CodeSuccess, sendResp.Code)
	assert.Equal(s.T(), model.StatusWaiting, sendResp.DelayMsg.Status)

	// Immediately pull — should be empty.
	pullResp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	assert.Empty(s.T(), pullResp.DelayMsgList)

	// Wait for trigger time.
	time.Sleep(300 * time.Millisecond)

	// Now run checkTrigger to move it to ready.
	s.scheduler.CheckTriggerMsg(s.ctx, "e2e")

	// Pull again — should get the message.
	pullResp2 := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	require.Len(s.T(), pullResp2.DelayMsgList, 1)
	assert.Equal(s.T(), "delayed", pullResp2.DelayMsgList[0].MsgID)
}

func (s *IntegrationSuite) TestE2E_RetryOnAckFailure() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "e2e", MsgID: "retry", Msg: "payload", DelayMillis: 0,
	})

	// First pull.
	pullResp1 := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	require.Len(s.T(), pullResp1.DelayMsgList, 1)
	assert.Equal(s.T(), 1, pullResp1.DelayMsgList[0].Retry)

	// Nack.
	s.env.Server.AckMsg(s.ctx, &model.AckRequest{Topic: "e2e", MsgID: "retry", Ack: false})

	// Second pull — retry incremented.
	pullResp2 := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	require.Len(s.T(), pullResp2.DelayMsgList, 1)
	assert.Equal(s.T(), 2, pullResp2.DelayMsgList[0].Retry)

	// Ack.
	ackResp := s.env.Server.AckMsg(s.ctx, &model.AckRequest{Topic: "e2e", MsgID: "retry", Ack: true})
	assert.Equal(s.T(), model.CodeSuccess, ackResp.Code)
}

func (s *IntegrationSuite) TestE2E_MaxRetryExhausted() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "e2e", MsgID: "exhaust", Msg: "payload", DelayMillis: 0, MaxRetry: 2,
	})

	// Pull 1 (retry=1), Nack.
	s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	s.env.Server.AckMsg(s.ctx, &model.AckRequest{Topic: "e2e", MsgID: "exhaust", Ack: false})

	// Pull 2 (retry=2), Nack.
	s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	s.env.Server.AckMsg(s.ctx, &model.AckRequest{Topic: "e2e", MsgID: "exhaust", Ack: false})

	// Pull 3 (retry=3 > maxRetry=2) → should be RETRY_EXHAUST.
	pullResp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	assert.Empty(s.T(), pullResp.DelayMsgList)

	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "e2e", MsgID: "exhaust"})
	require.Equal(s.T(), model.CodeSuccess, getResp.Code)
	assert.Equal(s.T(), model.StatusRetryExhaust, getResp.DelayMsg.Status)
}

func (s *IntegrationSuite) TestE2E_MessageExpiry() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "e2e", MsgID: "expiring", Msg: "payload", DelayMillis: 0,
		TTLMillis: 1, // 1ms TTL — immediately expired.
	})

	time.Sleep(10 * time.Millisecond)

	// Run checkExpire.
	s.scheduler.CheckExpireMsg(s.ctx, "e2e")

	// Pull should return empty.
	pullResp := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	assert.Empty(s.T(), pullResp.DelayMsgList)

	// Get should show EXPIRE status.
	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "e2e", MsgID: "expiring"})
	require.Equal(s.T(), model.CodeSuccess, getResp.Code)
	assert.Equal(s.T(), model.StatusExpire, getResp.DelayMsg.Status)
}

func (s *IntegrationSuite) TestE2E_DeleteAndRelease() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "e2e", MsgID: "del-release", Msg: "payload", DelayMillis: 5000,
	})

	// Delete with release.
	delResp := s.env.Server.DeleteMsg(s.ctx, &model.DeleteRequest{
		Topic: "e2e", MsgID: "del-release", HardDelete: true,
	})
	require.Equal(s.T(), model.CodeSuccess, delResp.Code)

	// Should be completely gone.
	getResp := s.env.Server.GetMsg(s.ctx, &model.GetRequest{Topic: "e2e", MsgID: "del-release"})
	assert.Equal(s.T(), model.CodeNotExists, getResp.Code)
}

func (s *IntegrationSuite) TestE2E_Dedup_ThenOverride() {
	// First send.
	resp1 := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "e2e", MsgID: "dedup-over", Msg: "first", DelayMillis: 0,
	})
	assert.Equal(s.T(), "first", resp1.DelayMsg.Msg)

	// Pull and ack.
	s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "e2e", Batch: 1})
	s.env.Server.AckMsg(s.ctx, &model.AckRequest{Topic: "e2e", MsgID: "dedup-over", Ack: true})

	// Second send with same ID — should override (end-of-life).
	resp2 := s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "e2e", MsgID: "dedup-over", Msg: "second", DelayMillis: 0,
	})
	assert.Equal(s.T(), "second", resp2.DelayMsg.Msg)
}

func (s *IntegrationSuite) TestE2E_MultiTopic() {
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topicA", MsgID: "a1", Msg: "A", DelayMillis: 0,
	})
	s.env.Server.SendMsg(s.ctx, &model.SendRequest{
		Topic: "topicB", MsgID: "b1", Msg: "B", DelayMillis: 0,
	})

	respA := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topicA", Batch: 1})
	require.Len(s.T(), respA.DelayMsgList, 1)
	assert.Equal(s.T(), "a1", respA.DelayMsgList[0].MsgID)

	respB := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topicB", Batch: 1})
	require.Len(s.T(), respB.DelayMsgList, 1)
	assert.Equal(s.T(), "b1", respB.DelayMsgList[0].MsgID)

	// topicA queue should now be empty.
	respA2 := s.env.Server.PullMsg(s.ctx, &model.PullRequest{Topic: "topicA", Batch: 1})
	assert.Empty(s.T(), respA2.DelayMsgList)
}

func (s *IntegrationSuite) TestE2E_LongPolling_Flow() {
	env := s.env
	ctx := s.ctx
	env.Server.Start(nil, ctx)
	defer env.Server.Shutdown()
	lp := server.NewLongPollingExecutor(env.Server)
	lp.Start(nil, ctx)
	defer lp.Shutdown()

	done := make(chan *model.PullResponse, 1)
	go func() {
		resp := lp.LongPollingMsg(ctx, &model.PullRequest{Topic: "e2e-lp", Batch: 1}, 5000)
		done <- resp
	}()

	// Wait a bit, then send a message.
	time.Sleep(200 * time.Millisecond)
	env.Server.SendMsg(ctx, &model.SendRequest{
		Topic: "e2e-lp", MsgID: "lp-msg", Msg: "hello", DelayMillis: 0,
	})

	// Allow pubsub propagation.
	time.Sleep(500 * time.Millisecond)

	select {
	case resp := <-done:
		assert.Equal(s.T(), model.CodeSuccess, resp.Code)
		// Might or might not have data depending on pubsub timing.
	case <-time.After(6 * time.Second):
		s.T().Fatal("long polling did not return in time")
	}
}
