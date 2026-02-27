package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rockcookies/go-bolt/config"
	"github.com/rockcookies/go-bolt/model"
	"github.com/rockcookies/go-bolt/monitor"
)

// Server is the core delay queue engine backed by Redis.
type Server struct {
	client  redis.UniversalClient
	cfg     *config.Config
	monitor *monitor.Monitor

	// local cache for topic active tags to avoid redundant Redis writes.
	activeCache    sync.Map // map[string]int64 (topic -> lastActiveTimestamp)
	activeCacheTTL time.Duration

	// event aggregation for pubsub ready notifications.
	readyEventMu     sync.Mutex
	readyEventTopics map[string]struct{}

	stopCh chan struct{}
}

// NewServer creates a new delay queue server.
func NewServer(client redis.UniversalClient, cfg *config.Config, mon *monitor.Monitor) *Server {
	return &Server{
		client:           client,
		cfg:              cfg,
		monitor:          mon,
		activeCacheTTL:   30 * time.Second,
		readyEventTopics: make(map[string]struct{}),
		stopCh:           make(chan struct{}),
	}
}

// SendMsg publishes a delay message.
func (s *Server) SendMsg(ctx context.Context, req *model.SendRequest) *model.SendResponse {
	if req.Topic == "" || req.Msg == "" {
		return &model.SendResponse{Code: model.CodeParamWrong, Msg: "topic and msg are required"}
	}

	s.active(ctx, req.Topic)

	now := time.Now().UnixMilli()

	delayMs := req.DelayMillis
	if delayMs < 0 {
		delayMs = 0
	}

	triggerTime := now + delayMs
	if delayMs <= 0 {
		triggerTime = now
	}

	ttl := req.TTLMillis
	if ttl <= 0 {
		ttl = s.cfg.TTLMillis
	}

	maxRetry := req.MaxRetry
	if maxRetry <= 0 {
		maxRetry = s.cfg.MaxRetry
	}

	msgID := req.MsgID
	if msgID == "" {
		msgID = genMsgID()
	}

	var status model.DelayMsgStatus
	if delayMs <= 100 {
		status = model.StatusReady
	} else {
		status = model.StatusWaiting
	}

	msg := &model.DelayMsg{
		Topic:       req.Topic,
		MsgID:       msgID,
		Msg:         req.Msg,
		ProduceTime: now,
		TriggerTime: triggerTime,
		ExpireTime:  triggerTime + ttl,
		MaxRetry:    maxRetry,
		Retry:       0,
		Status:      status,
	}

	// Try SET NX (dedup).
	saved := s.saveOrUpdateMsg(ctx, msg, true, false)
	if !saved {
		// Dedup: check if the existing message has ended its lifecycle.
		existing := s.getMsg(ctx, req.Topic, msgID)
		if existing != nil && existing.Status.IsEndLife() {
			// Override end-of-life message.
			s.saveOrUpdateMsg(ctx, msg, false, false)
		} else if existing != nil {
			// Message still alive, return existing (dedup).
			s.monitor.IncrSendMsg(req.Topic)
			return &model.SendResponse{Code: model.CodeSuccess, DelayMsg: existing}
		}
		// If existing is nil (race condition / expired key), just proceed.
	}

	ns := s.cfg.Namespace

	switch status {
	case model.StatusWaiting:
		s.client.ZAdd(ctx, waitingQueueKey(ns, req.Topic), redis.Z{
			Score:  float64(triggerTime),
			Member: msgID,
		})
	case model.StatusReady:
		s.client.LPush(ctx, readyQueueKey(ns, req.Topic), msgID)
		s.publishMsgReadyEvent(req.Topic)
	}

	// Register the topic as active.
	s.client.ZAdd(ctx, topicsKey(ns), redis.Z{
		Score:  float64(now),
		Member: req.Topic,
	})

	s.monitor.IncrSendMsg(req.Topic)
	return &model.SendResponse{Code: model.CodeSuccess, DelayMsg: msg}
}

// PullMsg pulls messages from the ready queue.
func (s *Server) PullMsg(ctx context.Context, req *model.PullRequest) *model.PullResponse {
	if req.Topic == "" {
		return &model.PullResponse{Code: model.CodeParamWrong, Msg: "topic is required"}
	}

	s.active(ctx, req.Topic)

	batch := req.Batch
	if batch <= 0 {
		batch = 1
	}

	ackTimeout := req.AckTimeoutMillis
	if ackTimeout <= 0 {
		ackTimeout = s.cfg.AckTimeoutMillis
	}

	return s.doPullMsg(ctx, req.Topic, batch, ackTimeout, 0)
}

func (s *Server) doPullMsg(ctx context.Context, topic string, batch int, ackTimeout int64, retryCount int) *model.PullResponse {
	ns := s.cfg.Namespace
	rKey := readyQueueKey(ns, topic)
	aKey := ackQueueKey(ns, topic)
	now := time.Now().UnixMilli()
	ackDeadline := now + ackTimeout

	msgIDs := make([]string, 0, batch)
	for range batch {
		result, err := pullMsgScript.Run(ctx, s.client, []string{rKey, aKey}, ackDeadline).Result()
		if err != nil || result == nil {
			break
		}
		msgIDs = append(msgIDs, fmt.Sprintf("%v", result))
	}

	if len(msgIDs) == 0 {
		return &model.PullResponse{Code: model.CodeSuccess}
	}

	endLifeIDs, inLifeMsgs := s.checkMsgLife(ctx, topic, msgIDs, true)

	// Remove end-of-life messages from ack queue.
	if len(endLifeIDs) > 0 {
		members := make([]any, len(endLifeIDs))
		for i, id := range endLifeIDs {
			members[i] = id
		}
		s.client.ZRem(ctx, aKey, members...)
	}

	// If all pulled messages are end-of-life and we haven't retried yet, try once more.
	if len(inLifeMsgs) == 0 && retryCount < 2 {
		return s.doPullMsg(ctx, topic, batch, ackTimeout, retryCount+1)
	}

	for _, msg := range inLifeMsgs {
		gap := now - msg.TriggerTime
		if gap >= 0 {
			s.monitor.RecordPullMsgTimeGap(msg.Topic, gap)
		}
	}

	s.monitor.IncrPullMsg(topic)
	return &model.PullResponse{Code: model.CodeSuccess, DelayMsgList: inLifeMsgs}
}

// HasReadyMsg checks if there are messages in the ready queue.
func (s *Server) HasReadyMsg(ctx context.Context, topic string) bool {
	ns := s.cfg.Namespace
	length, err := s.client.LLen(ctx, readyQueueKey(ns, topic)).Result()
	return err == nil && length > 0
}

// AckMsg acknowledges or negatively acknowledges a consumed message.
func (s *Server) AckMsg(ctx context.Context, req *model.AckRequest) *model.AckResponse {
	if req.Topic == "" || req.MsgID == "" {
		return &model.AckResponse{Code: model.CodeParamWrong, Msg: "topic and msgId are required"}
	}

	ns := s.cfg.Namespace
	aKey := ackQueueKey(ns, req.Topic)

	if req.Ack {
		// Positive ack: mark as consumed.
		msg := s.getMsg(ctx, req.Topic, req.MsgID)
		if msg == nil {
			return &model.AckResponse{Code: model.CodeNotExists, Msg: "msg not found"}
		}
		msg.Status = model.StatusConsumeOK
		s.saveOrUpdateMsg(ctx, msg, false, true)
		s.client.ZRem(ctx, aKey, req.MsgID)
	} else {
		// Negative ack: move back to ready queue for retry.
		rKey := readyQueueKey(ns, req.Topic)
		s.client.ZRem(ctx, aKey, req.MsgID)
		s.client.LPush(ctx, rKey, req.MsgID)
		s.publishMsgReadyEvent(req.Topic)
	}

	s.monitor.IncrAckMsg(req.Topic)
	return &model.AckResponse{Code: model.CodeSuccess}
}

// DeleteMsg deletes or releases a message.
func (s *Server) DeleteMsg(ctx context.Context, req *model.DeleteRequest) *model.DeleteResponse {
	if req.Topic == "" || req.MsgID == "" {
		return &model.DeleteResponse{Code: model.CodeParamWrong, Msg: "topic and msgId are required"}
	}

	ns := s.cfg.Namespace
	msg := s.getMsg(ctx, req.Topic, req.MsgID)
	if msg == nil {
		return &model.DeleteResponse{Code: model.CodeNotExists, Msg: "msg not found"}
	}

	if req.Release {
		// Hard delete: remove from Redis entirely.
		s.client.Del(ctx, msgKey(ns, req.Topic, req.MsgID))
		s.client.ZRem(ctx, waitingQueueKey(ns, req.Topic), req.MsgID)
		s.client.LRem(ctx, readyQueueKey(ns, req.Topic), 1, req.MsgID)
	} else {
		// Soft delete: mark as deleted.
		msg.Status = model.StatusDelete
		s.saveOrUpdateMsg(ctx, msg, false, true)
	}

	s.monitor.IncrDeleteMsg(req.Topic)
	return &model.DeleteResponse{Code: model.CodeSuccess}
}

// GetMsg retrieves a message by topic and msgId.
func (s *Server) GetMsg(ctx context.Context, req *model.GetRequest) *model.GetResponse {
	if req.Topic == "" || req.MsgID == "" {
		return &model.GetResponse{Code: model.CodeParamWrong, Msg: "topic and msgId are required"}
	}

	endLifeIDs, inLifeMsgs := s.checkMsgLife(ctx, req.Topic, []string{req.MsgID}, false)

	// Return message even if it's end-of-life.
	if len(inLifeMsgs) > 0 {
		s.monitor.IncrGetMsg(req.Topic)
		return &model.GetResponse{Code: model.CodeSuccess, DelayMsg: inLifeMsgs[0]}
	}

	if len(endLifeIDs) > 0 {
		// Get the end-of-life message to return it.
		msg := s.getMsg(ctx, req.Topic, req.MsgID)
		if msg != nil {
			s.monitor.IncrGetMsg(req.Topic)
			return &model.GetResponse{Code: model.CodeSuccess, DelayMsg: msg}
		}
	}

	return &model.GetResponse{Code: model.CodeNotExists, Msg: "msg not found"}
}

// checkMsgLife checks the lifecycle of a batch of messages.
// Returns the msgIDs that have ended their lifecycle, and the messages still alive.
// If isPull is true, retry count is checked and incremented.
func (s *Server) checkMsgLife(ctx context.Context, topic string, msgIDs []string, isPull bool) (endLifeIDs []string, inLifeMsgs []*model.DelayMsg) {
	if len(msgIDs) == 0 {
		return nil, nil
	}

	ns := s.cfg.Namespace
	now := time.Now().UnixMilli()

	// MGET all messages.
	keys := make([]string, len(msgIDs))
	for i, id := range msgIDs {
		keys[i] = msgKey(ns, topic, id)
	}
	results, err := s.client.MGet(ctx, keys...).Result()
	if err != nil {
		slog.Error("checkMsgLife MGET failed", "error", err)
		return nil, nil
	}

	for i, result := range results {
		if result == nil {
			endLifeIDs = append(endLifeIDs, msgIDs[i])
			s.monitor.IncrTriggerMsgEndLife(topic)
			continue
		}

		str, ok := result.(string)
		if !ok {
			endLifeIDs = append(endLifeIDs, msgIDs[i])
			s.monitor.IncrTriggerMsgEndLife(topic)
			continue
		}

		var msg model.DelayMsg
		if err := json.Unmarshal([]byte(str), &msg); err != nil {
			endLifeIDs = append(endLifeIDs, msgIDs[i])
			s.monitor.IncrTriggerMsgEndLife(topic)
			continue
		}

		// Already in terminal state.
		if msg.Status.IsEndLife() {
			endLifeIDs = append(endLifeIDs, msgIDs[i])
			s.monitor.IncrTriggerMsgEndLife(topic)
			continue
		}

		// Check expiry.
		if msg.ExpireTime < now {
			if msg.Retry == 0 {
				msg.Status = model.StatusExpire
			} else {
				msg.Status = model.StatusRetryExhaust
			}
			s.saveOrUpdateMsg(ctx, &msg, false, true)
			endLifeIDs = append(endLifeIDs, msgIDs[i])
			s.monitor.IncrTriggerMsgEndLife(topic)
			continue
		}

		// For pull operations, check retry exhaustion.
		if isPull {
			if msg.Retry >= msg.MaxRetry {
				msg.Status = model.StatusRetryExhaust
				s.saveOrUpdateMsg(ctx, &msg, false, true)
				endLifeIDs = append(endLifeIDs, msgIDs[i])
				s.monitor.IncrTriggerMsgEndLife(topic)
				continue
			}
			msg.Retry++
			msg.Status = model.StatusConsuming
			s.saveOrUpdateMsg(ctx, &msg, false, false)
		}

		inLifeMsgs = append(inLifeMsgs, &msg)
	}

	return endLifeIDs, inLifeMsgs
}

// getMsg retrieves a single message from Redis.
func (s *Server) getMsg(ctx context.Context, topic, msgID string) *model.DelayMsg {
	ns := s.cfg.Namespace
	result, err := s.client.Get(ctx, msgKey(ns, topic, msgID)).Result()
	if err != nil {
		return nil
	}
	var msg model.DelayMsg
	if err := json.Unmarshal([]byte(result), &msg); err != nil {
		return nil
	}
	return &msg
}

// saveOrUpdateMsg saves or updates a message in Redis.
// If checkExists is true, uses SET NX PX (dedup semantics); returns false if key already exists.
// If endLife is true, uses a short TTL (endLifeMsgExpireMillis).
func (s *Server) saveOrUpdateMsg(ctx context.Context, msg *model.DelayMsg, checkExists, endLife bool) bool {
	ns := s.cfg.Namespace
	key := msgKey(ns, msg.Topic, msg.MsgID)
	now := time.Now().UnixMilli()

	data, err := json.Marshal(msg)
	if err != nil {
		slog.Error("saveOrUpdateMsg marshal failed", "error", err)
		return false
	}

	if checkExists {
		normalTTL := msg.ExpireTime - now + s.cfg.EndLifeMsgExpireMillis*3
		if normalTTL <= 0 {
			normalTTL = s.cfg.EndLifeMsgExpireMillis
		}
		ok, err := s.client.SetNX(ctx, key, string(data), time.Duration(normalTTL)*time.Millisecond).Result()
		if err != nil {
			slog.Error("saveOrUpdateMsg SET NX failed", "error", err)
			return false
		}
		return ok
	}

	if endLife {
		s.client.Set(ctx, key, string(data), time.Duration(s.cfg.EndLifeMsgExpireMillis)*time.Millisecond)
	} else {
		normalTTL := msg.ExpireTime - now + s.cfg.EndLifeMsgExpireMillis*3
		if normalTTL <= 0 {
			normalTTL = s.cfg.EndLifeMsgExpireMillis
		}
		s.client.Set(ctx, key, string(data), time.Duration(normalTTL)*time.Millisecond)
	}
	return true
}

// active marks a topic as active (with local cache to reduce Redis writes).
func (s *Server) active(ctx context.Context, topic string) {
	now := time.Now().UnixMilli()

	if cached, ok := s.activeCache.Load(topic); ok {
		if ts, ok := cached.(int64); ok && now-ts < s.activeCacheTTL.Milliseconds() {
			return
		}
	}

	ns := s.cfg.Namespace
	ttl := time.Duration(s.cfg.TopicActiveTagTimeoutMillis*3) * time.Millisecond
	s.client.Set(ctx, activeTagKey(ns, topic), strconv.FormatInt(now, 10), ttl)
	s.activeCache.Store(topic, now)
}

// publishMsgReadyEvent queues a topic for batch publishing of ready events.
func (s *Server) publishMsgReadyEvent(topic string) {
	s.readyEventMu.Lock()
	s.readyEventTopics[topic] = struct{}{}
	s.readyEventMu.Unlock()
}

// startReadyEventPublisher starts a background goroutine that batches and publishes
// ready events every 100ms.
func (s *Server) startReadyEventPublisher(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)

	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			case <-ticker.C:
				s.flushReadyEvents(ctx)
			}
		}
	}()
}

func (s *Server) flushReadyEvents(ctx context.Context) {
	s.readyEventMu.Lock()
	if len(s.readyEventTopics) == 0 {
		s.readyEventMu.Unlock()
		return
	}
	topics := s.readyEventTopics
	s.readyEventTopics = make(map[string]struct{})
	s.readyEventMu.Unlock()

	channel := publishChannel(s.cfg.Namespace)
	for topic := range topics {
		payload, _ := json.Marshal(map[string]string{"topic": topic})
		if err := s.client.Publish(ctx, channel, string(payload)).Err(); err != nil {
			slog.Error("publish ready event failed", "topic", topic, "error", err)
		}
	}
}

// Start begins background goroutines (ready event publisher).
func (s *Server) Start(ctx context.Context) {
	s.startReadyEventPublisher(ctx)
}

// Stop signals all background goroutines to stop.
func (s *Server) Stop() {
	close(s.stopCh)
}

func genMsgID() string {
	return strings.ReplaceAll(uuid.New().String(), "-", "")
}
