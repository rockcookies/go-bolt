package server

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/rockcookies/go-bolt/config"
	ibroker "github.com/rockcookies/go-bolt/internal/broker"
	ilog "github.com/rockcookies/go-bolt/internal/log"
	"github.com/rockcookies/go-bolt/monitor"
)

// SchedulerParams contains all dependencies required by Scheduler.
// Use NewScheduler for the common case; use NewSchedulerWithParams in tests
// with injected mocks.
type SchedulerParams struct {
	Broker  ibroker.Broker
	Config  *config.Config
	Monitor *monitor.Monitor
	Logger  ilog.Logger
	// Server is kept for business-logic helpers (checkMsgLife, publishMsgReadyEvent).
	Server *Server
}

// Scheduler manages the periodic background tasks that drive the delay queue.
type Scheduler struct {
	broker  ibroker.Broker
	cfg     *config.Config
	monitor *monitor.Monitor
	logger  ilog.Logger
	server  *Server

	workerPool chan struct{}
	workerWg   sync.WaitGroup // tracks in-flight worker goroutines
}

// NewScheduler creates a Scheduler using the Server's own broker and config.
// This is the primary constructor for production and tests.
func NewScheduler(server *Server) *Scheduler {
	return NewSchedulerWithParams(SchedulerParams{
		Broker:  server.Broker(),
		Config:  server.Config(),
		Monitor: server.Monitor(),
		Logger:  server.logger,
		Server:  server,
	})
}

// NewSchedulerWithParams creates a Scheduler with explicit dependency injection.
func NewSchedulerWithParams(p SchedulerParams) *Scheduler {
	if p.Logger == nil {
		p.Logger = ilog.NewDefaultLogger()
	}
	workers := p.Config.ScheduleWorkers
	if workers <= 0 {
		workers = 4
	}
	return &Scheduler{
		broker:     p.Broker,
		cfg:        p.Config,
		monitor:    p.Monitor,
		logger:     p.Logger,
		server:     p.Server,
		workerPool: make(chan struct{}, workers),
	}
}

// Start begins the periodic scheduling loops.
// If wg is non-nil each goroutine registers itself so callers can wait for completion.
func (sc *Scheduler) Start(wg *sync.WaitGroup, ctx context.Context) {
	msgInterval := time.Duration(sc.cfg.MsgScheduleMillis) * time.Millisecond
	topicInterval := time.Duration(sc.cfg.TopicScheduleSeconds) * time.Second

	// Message schedule ticker: checkTrigger, checkTimeout, checkExpire.
	if wg != nil {
		wg.Add(1)
	}
	go func() {
		if wg != nil {
			defer wg.Done()
		}
		ticker := time.NewTicker(msgInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				sc.runMsgSchedule(ctx)
			}
		}
	}()

	// Topic activity check ticker.
	if wg != nil {
		wg.Add(1)
	}
	go func() {
		if wg != nil {
			defer wg.Done()
		}
		ticker := time.NewTicker(topicInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				sc.runTopicSchedule(ctx)
			}
		}
	}()
}

// Shutdown waits for all in-flight worker goroutines to finish.
// It should be called after the context passed to Start has been cancelled.
func (sc *Scheduler) Shutdown() {
	sc.workerWg.Wait()
}

func (sc *Scheduler) runMsgSchedule(ctx context.Context) {
	topics, err := sc.broker.GetAllTopics(ctx)
	if err != nil {
		sc.logger.Error("runMsgSchedule GetAllTopics failed", "error", err)
		return
	}
	for _, topic := range topics {
		t := topic
		sc.submit(func() { sc.CheckTriggerMsg(ctx, t) })
		sc.submit(func() { sc.CheckTimeoutMsg(ctx, t) })
		sc.submit(func() { sc.CheckExpireMsg(ctx, t) })
	}
}

func (sc *Scheduler) runTopicSchedule(ctx context.Context) {
	topics, err := sc.broker.GetAllTopics(ctx)
	if err != nil {
		sc.logger.Error("runTopicSchedule GetAllTopics failed", "error", err)
		return
	}
	for _, topic := range topics {
		t := topic
		sc.submit(func() { sc.CheckActive(ctx, t) })
	}
}

func (sc *Scheduler) submit(fn func()) {
	select {
	case sc.workerPool <- struct{}{}:
		sc.workerWg.Add(1)
		go func() {
			defer sc.workerWg.Done()
			defer func() { <-sc.workerPool }()
			fn()
		}()
	default:
		// Worker pool full, skip this iteration.
	}
}

// CheckTriggerMsg moves messages from the waiting queue to the ready queue
// when their trigger time has been reached.
func (sc *Scheduler) CheckTriggerMsg(ctx context.Context, topic string) {
	lkKey := sc.broker.LockKey("trigger", topic)
	lk := sc.broker.TryLock(ctx, lkKey, time.Duration(sc.cfg.MsgScheduleMillis)*time.Millisecond)
	if lk == nil {
		return
	}
	defer lk.Unlock(ctx)

	batchSize := sc.cfg.CheckTriggerBatchSize
	now := time.Now().UnixMilli()

	for {
		// Get messages whose trigger time has been reached (with TriggerGraceMillis grace).
		msgIDs, err := sc.broker.GetDueWaiting(ctx, topic, now+sc.cfg.TriggerGraceMillis, batchSize)
		if err != nil || len(msgIDs) == 0 {
			return
		}

		endLifeIDs, inLifeMsgs := sc.server.checkMsgLife(ctx, topic, msgIDs, false)

		// Remove end-of-life messages from waiting queue.
		if len(endLifeIDs) > 0 {
			members := make([]interface{}, len(endLifeIDs))
			for i, id := range endLifeIDs {
				members[i] = id
			}
			if err := sc.broker.RemoveFromWaiting(ctx, topic, members...); err != nil {
				sc.logger.Error("CheckTriggerMsg RemoveFromWaiting failed", "topic", topic, "error", err)
			}
		}

		// Move alive messages from waiting to ready atomically.
		if len(inLifeMsgs) > 0 {
			ids := make([]string, len(inLifeMsgs))
			for i, msg := range inLifeMsgs {
				ids[i] = msg.MsgID
			}
			if err := sc.broker.MoveWaitingToReady(ctx, topic, ids); err != nil {
				sc.logger.Error("CheckTriggerMsg MoveWaitingToReady failed", "topic", topic, "error", err)
			}
			sc.server.publishMsgReadyEvent(topic)

			for _, msg := range inLifeMsgs {
				gap := time.Now().UnixMilli() - msg.TriggerTime
				if gap >= 0 {
					sc.monitor.RecordReadyQueueTimeGap(topic, gap)
				}
				sc.monitor.IncrTriggerMsgReady(topic)
			}
		}

		if int64(len(msgIDs)) < batchSize {
			return
		}
	}
}

// CheckTimeoutMsg moves messages from the ack queue back to the ready queue
// when their ack deadline has expired.
func (sc *Scheduler) CheckTimeoutMsg(ctx context.Context, topic string) {
	lkKey := sc.broker.LockKey("timeout", topic)
	lk := sc.broker.TryLock(ctx, lkKey, time.Duration(sc.cfg.MsgScheduleMillis)*time.Millisecond)
	if lk == nil {
		return
	}
	defer lk.Unlock(ctx)

	batchSize := sc.cfg.CheckTriggerBatchSize
	now := time.Now().UnixMilli()

	for {
		msgIDs, err := sc.broker.GetDueAck(ctx, topic, now, batchSize)
		if err != nil || len(msgIDs) == 0 {
			return
		}

		endLifeIDs, inLifeMsgs := sc.server.checkMsgLife(ctx, topic, msgIDs, false)

		// Remove end-of-life messages from ack queue.
		if len(endLifeIDs) > 0 {
			members := make([]interface{}, len(endLifeIDs))
			for i, id := range endLifeIDs {
				members[i] = id
			}
			if err := sc.broker.RemoveFromAck(ctx, topic, members...); err != nil {
				sc.logger.Error("CheckTimeoutMsg RemoveFromAck failed", "topic", topic, "error", err)
			}
		}

		// Move timed-out messages back to ready queue.
		if len(inLifeMsgs) > 0 {
			ids := make([]string, len(inLifeMsgs))
			for i, msg := range inLifeMsgs {
				ids[i] = msg.MsgID
				sc.monitor.IncrTriggerMsgTimeout(topic)
			}
			if err := sc.broker.MoveAckToReady(ctx, topic, ids); err != nil {
				sc.logger.Error("CheckTimeoutMsg MoveAckToReady failed", "topic", topic, "error", err)
			}
		}

		if int64(len(msgIDs)) < batchSize {
			return
		}
	}
}

// CheckExpireMsg scans the ready queue and removes messages that have ended their lifecycle.
func (sc *Scheduler) CheckExpireMsg(ctx context.Context, topic string) {
	lkKey := sc.broker.LockKey("expire", topic)
	lk := sc.broker.TryLock(ctx, lkKey, time.Duration(sc.cfg.MsgScheduleMillis)*time.Millisecond)
	if lk == nil {
		return
	}
	defer lk.Unlock(ctx)

	length, err := sc.broker.ReadyQueueLen(ctx, topic)
	if err != nil || length == 0 {
		return
	}

	batchSize := sc.cfg.CheckExpireBatchSize
	for i := int64(0); i < length; i += batchSize {
		count := batchSize
		if i+count > length {
			count = length - i
		}
		msgIDs, err := sc.broker.GetReadyMsgIDs(ctx, topic, i, count)
		if err != nil || len(msgIDs) == 0 {
			continue
		}

		endLifeIDs, _ := sc.server.checkMsgLife(ctx, topic, msgIDs, false)
		for _, id := range endLifeIDs {
			if err := sc.broker.RemoveFromReady(ctx, topic, id); err != nil {
				sc.logger.Error("CheckExpireMsg RemoveFromReady failed", "topic", topic, "error", err)
			}
		}
	}
}

// CheckActive checks if a topic is still active and performs two-phase eviction
// for inactive topics.
func (sc *Scheduler) CheckActive(ctx context.Context, topic string) {
	lkKey := sc.broker.LockKey("active", topic)
	lk := sc.broker.TryLock(ctx, lkKey, time.Duration(sc.cfg.TopicScheduleSeconds)*time.Second)
	if lk == nil {
		return
	}
	defer lk.Unlock(ctx)

	active := sc.isTopicActive(ctx, topic)

	if active {
		// Ensure topic is in the main topics set.
		if err := sc.broker.RegisterTopic(ctx, topic, float64(time.Now().UnixMilli())); err != nil {
			sc.logger.Warn("CheckActive RegisterTopic failed", "topic", topic, "error", err)
		}
		// Remove from tmp if present.
		_ = sc.broker.RemoveTopicFromTmp(ctx, topic)
		// Remove inactive tag.
		if rdb, ok := sc.broker.(*ibroker.RDB); ok {
			_ = sc.broker.Del(ctx, rdb.InactiveTagKey(topic))
		}
		return
	}

	// Check if we already tagged this topic as inactive.
	err := sc.broker.GetInactiveTag(ctx, topic)
	if err != nil {
		// First time seeing it inactive: move from topics to topics_tmp.
		score, err2 := sc.broker.GetTopicScore(ctx, ibroker.BucketTopics, topic)
		if err2 == nil {
			_ = sc.broker.AddTopicToTmp(ctx, topic, score)
		}
		_ = sc.broker.RemoveTopicFromPrimary(ctx, topic)
		// Set inactive tag with TTL.
		ttl := time.Duration(sc.cfg.TopicScheduleSeconds*4) * time.Second
		_ = sc.broker.SetInactiveTag(ctx, topic, ttl)
		return
	}

	// Second time: inactive tag exists -> fully remove from tmp.
	_ = sc.broker.RemoveTopicFromTmp(ctx, topic)
	if rdb, ok := sc.broker.(*ibroker.RDB); ok {
		_ = sc.broker.Del(ctx, rdb.InactiveTagKey(topic))
	}
}

func (sc *Scheduler) isTopicActive(ctx context.Context, topic string) bool {
	// Check active tag.
	result, err := sc.broker.GetActiveTag(ctx, topic)
	if err == nil && result != "" {
		ts, err := strconv.ParseInt(result, 10, 64)
		if err == nil {
			if time.Now().UnixMilli()-ts < sc.cfg.TopicActiveTagTimeoutMillis {
				return true
			}
		}
	}

	// Check if any queue has data.
	wLen, _ := sc.broker.WaitingQueueLen(ctx, topic)
	if wLen > 0 {
		return true
	}
	rLen, _ := sc.broker.ReadyQueueLen(ctx, topic)
	if rLen > 0 {
		return true
	}
	aLen, _ := sc.broker.AckQueueLen(ctx, topic)
	return aLen > 0
}
