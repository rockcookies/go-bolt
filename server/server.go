package server

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rockcookies/go-bolt/config"
	ibroker "github.com/rockcookies/go-bolt/internal/broker"
	ilog "github.com/rockcookies/go-bolt/internal/log"
	"github.com/rockcookies/go-bolt/model"
	"github.com/rockcookies/go-bolt/monitor"
)

// Server is the core delay queue engine backed by Redis.
type Server struct {
	broker  ibroker.Broker
	cfg     *config.Config
	monitor *monitor.Monitor
	logger  ilog.Logger

	// local cache for topic active tags to avoid redundant Redis writes.
	activeCache sync.Map // map[string]int64 (topic -> lastActiveTimestamp)

	// event aggregation for pubsub ready notifications.
	readyEventMu     sync.Mutex
	readyEventTopics map[string]struct{}

	done chan struct{}
}

// NewServer creates a new delay queue server backed by a raw Redis client.
// This is the primary constructor for production and test use.
func NewServer(client redis.UniversalClient, cfg *config.Config, mon *monitor.Monitor) *Server {
	b := ibroker.NewRDB(client, cfg.Namespace)
	return NewServerWithBroker(b, cfg, mon, ilog.NewDefaultLogger())
}

// NewServerWithBroker creates a Server with full dependency injection.
// Prefer this constructor in tests that use a mock Broker.
func NewServerWithBroker(b ibroker.Broker, cfg *config.Config, mon *monitor.Monitor, logger ilog.Logger) *Server {
	if logger == nil {
		logger = ilog.NewDefaultLogger()
	}
	return &Server{
		broker:           b,
		cfg:              cfg,
		monitor:          mon,
		logger:           logger,
		readyEventTopics: make(map[string]struct{}),
		done:             make(chan struct{}),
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
	if delayMs <= s.cfg.DirectReadyThresholdMillis {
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

	switch status {
	case model.StatusWaiting:
		if err := s.broker.EnqueueWaiting(ctx, req.Topic, msgID, triggerTime); err != nil {
			s.logger.Error("SendMsg EnqueueWaiting failed", "topic", req.Topic, "error", err)
			return &model.SendResponse{Code: model.CodeInternalError, Msg: "failed to enqueue message"}
		}
	case model.StatusReady:
		if err := s.broker.EnqueueReady(ctx, req.Topic, msgID); err != nil {
			s.logger.Error("SendMsg EnqueueReady failed", "topic", req.Topic, "error", err)
			return &model.SendResponse{Code: model.CodeInternalError, Msg: "failed to enqueue message"}
		}
		s.publishMsgReadyEvent(req.Topic)
	}

	// Register the topic as active.
	if err := s.broker.RegisterTopic(ctx, req.Topic, float64(now)); err != nil {
		s.logger.Warn("SendMsg RegisterTopic failed", "topic", req.Topic, "error", err)
	}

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
	now := time.Now().UnixMilli()
	ackDeadline := now + ackTimeout

	msgIDs := make([]string, 0, batch)
	for range batch {
		msgID, err := s.broker.PullFromReady(ctx, topic, ackDeadline)
		if err != nil || msgID == "" {
			break
		}
		msgIDs = append(msgIDs, msgID)
	}

	if len(msgIDs) == 0 {
		return &model.PullResponse{Code: model.CodeSuccess}
	}

	endLifeIDs, inLifeMsgs := s.checkMsgLife(ctx, topic, msgIDs, true)

	// Remove end-of-life messages from ack queue.
	if len(endLifeIDs) > 0 {
		members := make([]interface{}, len(endLifeIDs))
		for i, id := range endLifeIDs {
			members[i] = id
		}
		if err := s.broker.RemoveFromAck(ctx, topic, members...); err != nil {
			s.logger.Warn("doPullMsg RemoveFromAck failed", "topic", topic, "error", err)
		}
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
	length, err := s.broker.ReadyQueueLen(ctx, topic)
	return err == nil && length > 0
}

// AckMsg acknowledges or negatively acknowledges a consumed message.
func (s *Server) AckMsg(ctx context.Context, req *model.AckRequest) *model.AckResponse {
	if req.Topic == "" || req.MsgID == "" {
		return &model.AckResponse{Code: model.CodeParamWrong, Msg: "topic and msgId are required"}
	}

	if req.Ack {
		// Positive ack: mark as consumed.
		msg := s.getMsg(ctx, req.Topic, req.MsgID)
		if msg == nil {
			return &model.AckResponse{Code: model.CodeNotExists, Msg: "msg not found"}
		}
		msg.Status = model.StatusConsumeOK
		s.saveOrUpdateMsg(ctx, msg, false, true)
		if err := s.broker.RemoveFromAck(ctx, req.Topic, req.MsgID); err != nil {
			s.logger.Warn("AckMsg RemoveFromAck failed", "topic", req.Topic, "error", err)
		}
	} else {
		// Negative ack: move back to ready queue for retry atomically.
		if err := s.broker.MoveAckToReady(ctx, req.Topic, []string{req.MsgID}); err != nil {
			s.logger.Warn("AckMsg MoveAckToReady failed", "topic", req.Topic, "error", err)
		}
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

	msg := s.getMsg(ctx, req.Topic, req.MsgID)
	if msg == nil {
		return &model.DeleteResponse{Code: model.CodeNotExists, Msg: "msg not found"}
	}

	if req.HardDelete {
		// Hard delete: remove from Redis entirely.
		_ = s.broker.DeleteMsg(ctx, req.Topic, req.MsgID)
		_ = s.broker.RemoveFromWaiting(ctx, req.Topic, req.MsgID)
		_ = s.broker.RemoveFromReady(ctx, req.Topic, req.MsgID)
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

	now := time.Now().UnixMilli()

	results, err := s.broker.GetMsgMulti(ctx, topic, msgIDs)
	if err != nil {
		s.logger.Error("checkMsgLife GetMsgMulti failed", "topic", topic, "error", err)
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
	result, err := s.broker.GetMsg(ctx, topic, msgID)
	if err != nil || result == "" {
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
// If endLife is true, uses a short TTL (EndLifeMsgExpireMillis).
func (s *Server) saveOrUpdateMsg(ctx context.Context, msg *model.DelayMsg, checkExists, endLife bool) bool {
	now := time.Now().UnixMilli()

	data, err := json.Marshal(msg)
	if err != nil {
		s.logger.Error("saveOrUpdateMsg marshal failed", "error", err)
		return false
	}
	dataStr := string(data)

	normalTTLMs := func() time.Duration {
		ttl := msg.ExpireTime - now + s.cfg.EndLifeMsgExpireMillis*s.cfg.NormalMsgTTLMultiplier
		if ttl <= 0 {
			ttl = s.cfg.EndLifeMsgExpireMillis
		}
		return time.Duration(ttl) * time.Millisecond
	}

	if checkExists {
		ok, err := s.broker.SaveMsgNX(ctx, msg.Topic, msg.MsgID, dataStr, normalTTLMs())
		if err != nil {
			s.logger.Error("saveOrUpdateMsg SaveMsgNX failed", "error", err)
			return false
		}
		return ok
	}

	var ttl time.Duration
	if endLife {
		ttl = time.Duration(s.cfg.EndLifeMsgExpireMillis) * time.Millisecond
	} else {
		ttl = normalTTLMs()
	}

	if err := s.broker.SaveMsg(ctx, msg.Topic, msg.MsgID, dataStr, ttl); err != nil {
		s.logger.Error("saveOrUpdateMsg SaveMsg failed", "error", err)
	}
	return true
}

// active marks a topic as active (with local cache to reduce Redis writes).
func (s *Server) active(ctx context.Context, topic string) {
	now := time.Now().UnixMilli()

	cacheTTLMs := s.cfg.ActiveCacheTTLSeconds * 1000
	if cached, ok := s.activeCache.Load(topic); ok {
		if ts, ok := cached.(int64); ok && now-ts < cacheTTLMs {
			return
		}
	}

	ttl := time.Duration(s.cfg.TopicActiveTagTimeoutMillis*3) * time.Millisecond
	if err := s.broker.SetActiveTag(ctx, topic, strconv.FormatInt(now, 10), ttl); err != nil {
		s.logger.Warn("active SetActiveTag failed", "topic", topic, "error", err)
	}
	s.activeCache.Store(topic, now)
}

// publishMsgReadyEvent queues a topic for batch publishing of ready events.
func (s *Server) publishMsgReadyEvent(topic string) {
	s.readyEventMu.Lock()
	s.readyEventTopics[topic] = struct{}{}
	s.readyEventMu.Unlock()
}

// startReadyEventPublisher starts a background goroutine that batches and publishes
// ready events every ReadyEventFlushMillis ms.
func (s *Server) startReadyEventPublisher(wg *sync.WaitGroup, ctx context.Context) {
	if wg != nil {
		wg.Add(1)
	}
	ticker := time.NewTicker(time.Duration(s.cfg.ReadyEventFlushMillis) * time.Millisecond)

	go func() {
		if wg != nil {
			defer wg.Done()
		}
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				s.flushReadyEvents(ctx)
				return
			case <-s.done:
				s.flushReadyEvents(ctx)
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

	for topic := range topics {
		if err := s.broker.PublishReadyEvent(ctx, topic); err != nil {
			s.logger.Error("flushReadyEvents PublishReadyEvent failed", "topic", topic, "error", err)
		}
	}
}

// Start begins background goroutines (ready event publisher).
// If wg is non-nil, the goroutine is tracked so callers can wait for it to finish.
func (s *Server) Start(wg *sync.WaitGroup, ctx context.Context) {
	s.startReadyEventPublisher(wg, ctx)
}

// Shutdown signals all background goroutines to stop.
func (s *Server) Shutdown() {
	close(s.done)
}

// Broker returns the underlying broker (e.g. for re-use in Scheduler/LongPolling).
func (s *Server) Broker() ibroker.Broker {
	return s.broker
}

// Config returns the server configuration.
func (s *Server) Config() *config.Config {
	return s.cfg
}

// Monitor returns the server monitor.
func (s *Server) Monitor() *monitor.Monitor {
	return s.monitor
}

func genMsgID() string {
	return strings.ReplaceAll(uuid.New().String(), "-", "")
}
