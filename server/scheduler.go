package server

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rockcookies/go-bolt/pkg/lock"
)

// Scheduler manages the periodic background tasks that drive the delay queue.
type Scheduler struct {
	server     *Server
	workerPool chan struct{}
	stopCh     chan struct{}
}

// NewScheduler creates a new scheduler for the given server.
func NewScheduler(server *Server) *Scheduler {
	workers := server.cfg.ScheduleWorkers
	if workers <= 0 {
		workers = 4
	}
	return &Scheduler{
		server:     server,
		workerPool: make(chan struct{}, workers),
		stopCh:     make(chan struct{}),
	}
}

// Start begins the periodic scheduling loops.
func (sc *Scheduler) Start(ctx context.Context) {
	msgInterval := time.Duration(sc.server.cfg.MsgScheduleMillis) * time.Millisecond
	topicInterval := time.Duration(sc.server.cfg.TopicScheduleSeconds) * time.Second

	// Message schedule ticker: checkTrigger, checkTimeout, checkExpire.
	go func() {
		ticker := time.NewTicker(msgInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-sc.stopCh:
				return
			case <-ticker.C:
				sc.runMsgSchedule(ctx)
			}
		}
	}()

	// Topic activity check ticker.
	go func() {
		ticker := time.NewTicker(topicInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-sc.stopCh:
				return
			case <-ticker.C:
				sc.runTopicSchedule(ctx)
			}
		}
	}()
}

// Stop signals the scheduler to stop.
func (sc *Scheduler) Stop() {
	close(sc.stopCh)
}

func (sc *Scheduler) runMsgSchedule(ctx context.Context) {
	topics := sc.getAllTopics(ctx)
	for _, topic := range topics {
		t := topic
		sc.submit(func() { sc.CheckTriggerMsg(ctx, t) })
		sc.submit(func() { sc.CheckTimeoutMsg(ctx, t) })
		sc.submit(func() { sc.CheckExpireMsg(ctx, t) })
	}
}

func (sc *Scheduler) runTopicSchedule(ctx context.Context) {
	topics := sc.getAllTopics(ctx)
	for _, topic := range topics {
		t := topic
		sc.submit(func() { sc.CheckActive(ctx, t) })
	}
}

func (sc *Scheduler) submit(fn func()) {
	select {
	case sc.workerPool <- struct{}{}:
		go func() {
			defer func() { <-sc.workerPool }()
			fn()
		}()
	default:
		// Worker pool full, skip this iteration.
	}
}

func (sc *Scheduler) getAllTopics(ctx context.Context) []string {
	ns := sc.server.cfg.Namespace
	var topics []string

	members1, err := sc.server.client.ZRangeByScore(ctx, topicsKey(ns), &redis.ZRangeBy{
		Min: "-inf", Max: "+inf",
	}).Result()
	if err == nil {
		topics = append(topics, members1...)
	}

	members2, err := sc.server.client.ZRangeByScore(ctx, topicsTmpKey(ns), &redis.ZRangeBy{
		Min: "-inf", Max: "+inf",
	}).Result()
	if err == nil {
		topics = append(topics, members2...)
	}

	// Deduplicate.
	seen := make(map[string]struct{}, len(topics))
	deduped := topics[:0]
	for _, t := range topics {
		if _, ok := seen[t]; !ok {
			seen[t] = struct{}{}
			deduped = append(deduped, t)
		}
	}
	return deduped
}

// CheckTriggerMsg moves messages from the waiting queue to the ready queue
// when their trigger time has been reached.
func (sc *Scheduler) CheckTriggerMsg(ctx context.Context, topic string) {
	s := sc.server
	ns := s.cfg.Namespace

	lk := lock.TryLock(ctx, s.client, lockKey("trigger", ns, topic), time.Duration(s.cfg.MsgScheduleMillis)*time.Millisecond)
	if lk == nil {
		return
	}
	defer lk.Unlock(ctx)

	wKey := waitingQueueKey(ns, topic)
	rKey := readyQueueKey(ns, topic)
	batchSize := s.cfg.CheckTriggerBatchSize
	now := time.Now().UnixMilli()

	for {
		// Get messages whose trigger time has been reached (with 100ms grace).
		msgIDs, err := s.client.ZRangeByScore(ctx, wKey, &redis.ZRangeBy{
			Min:    "0",
			Max:    strconv.FormatInt(now+100, 10),
			Offset: 0,
			Count:  batchSize,
		}).Result()
		if err != nil || len(msgIDs) == 0 {
			return
		}

		endLifeIDs, inLifeMsgs := s.checkMsgLife(ctx, topic, msgIDs, false)

		// Remove end-of-life messages from waiting queue.
		if len(endLifeIDs) > 0 {
			members := make([]any, len(endLifeIDs))
			for i, id := range endLifeIDs {
				members[i] = id
			}
			s.client.ZRem(ctx, wKey, members...)
		}

		// Move alive messages from waiting to ready using Lua.
		if len(inLifeMsgs) > 0 {
			args := make([]any, 0, len(inLifeMsgs)+1)
			args = append(args, strconv.Itoa(len(inLifeMsgs)))
			for _, msg := range inLifeMsgs {
				args = append(args, msg.MsgID)
			}
			if err := zremLpushScript.Run(ctx, s.client, []string{wKey, rKey}, args...).Err(); err != nil && err != redis.Nil {
				slog.Error("checkTrigger zremLpush failed", "topic", topic, "error", err)
			}
			s.publishMsgReadyEvent(topic)

			for _, msg := range inLifeMsgs {
				gap := time.Now().UnixMilli() - msg.TriggerTime
				if gap >= 0 {
					s.monitor.RecordReadyQueueTimeGap(topic, gap)
				}
				s.monitor.IncrTriggerMsgReady(topic)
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
	s := sc.server
	ns := s.cfg.Namespace

	lk := lock.TryLock(ctx, s.client, lockKey("timeout", ns, topic), time.Duration(s.cfg.MsgScheduleMillis)*time.Millisecond)
	if lk == nil {
		return
	}
	defer lk.Unlock(ctx)

	aKey := ackQueueKey(ns, topic)
	rKey := readyQueueKey(ns, topic)
	batchSize := s.cfg.CheckTriggerBatchSize
	now := time.Now().UnixMilli()

	for {
		msgIDs, err := s.client.ZRangeByScore(ctx, aKey, &redis.ZRangeBy{
			Min:    "0",
			Max:    strconv.FormatInt(now, 10),
			Offset: 0,
			Count:  batchSize,
		}).Result()
		if err != nil || len(msgIDs) == 0 {
			return
		}

		endLifeIDs, inLifeMsgs := s.checkMsgLife(ctx, topic, msgIDs, false)

		// Remove end-of-life messages from ack queue.
		if len(endLifeIDs) > 0 {
			members := make([]any, len(endLifeIDs))
			for i, id := range endLifeIDs {
				members[i] = id
			}
			s.client.ZRem(ctx, aKey, members...)
		}

		// Move timed-out messages back to ready queue.
		if len(inLifeMsgs) > 0 {
			args := make([]any, 0, len(inLifeMsgs)+1)
			args = append(args, strconv.Itoa(len(inLifeMsgs)))
			for _, msg := range inLifeMsgs {
				args = append(args, msg.MsgID)
				s.monitor.IncrTriggerMsgTimeout(topic)
			}
			if err := zremLpushScript.Run(ctx, s.client, []string{aKey, rKey}, args...).Err(); err != nil && err != redis.Nil {
				slog.Error("checkTimeout zremLpush failed", "topic", topic, "error", err)
			}
		}

		if int64(len(msgIDs)) < batchSize {
			return
		}
	}
}

// CheckExpireMsg scans the ready queue and removes messages that have ended their lifecycle.
func (sc *Scheduler) CheckExpireMsg(ctx context.Context, topic string) {
	s := sc.server
	ns := s.cfg.Namespace

	lk := lock.TryLock(ctx, s.client, lockKey("expire", ns, topic), time.Duration(s.cfg.MsgScheduleMillis)*time.Millisecond)
	if lk == nil {
		return
	}
	defer lk.Unlock(ctx)

	rKey := readyQueueKey(ns, topic)
	length, err := s.client.LLen(ctx, rKey).Result()
	if err != nil || length == 0 {
		return
	}

	batchSize := int64(100)
	for i := int64(0); i < length; i += batchSize {
		end := i + batchSize - 1
		if end >= length {
			end = length - 1
		}
		msgIDs, err := s.client.LRange(ctx, rKey, i, end).Result()
		if err != nil || len(msgIDs) == 0 {
			continue
		}

		endLifeIDs, _ := s.checkMsgLife(ctx, topic, msgIDs, false)
		for _, id := range endLifeIDs {
			s.client.LRem(ctx, rKey, 0, id)
		}
	}
}

// CheckActive checks if a topic is still active and performs two-phase eviction
// for inactive topics.
func (sc *Scheduler) CheckActive(ctx context.Context, topic string) {
	s := sc.server
	ns := s.cfg.Namespace

	lk := lock.TryLock(ctx, s.client, lockKey("active", ns, topic), time.Duration(s.cfg.TopicScheduleSeconds)*time.Second)
	if lk == nil {
		return
	}
	defer lk.Unlock(ctx)

	active := sc.isTopicActive(ctx, ns, topic)

	tKey := topicsKey(ns)
	tTmpKey := topicsTmpKey(ns)
	iTagKey := inactiveTagKey(ns, topic)

	if active {
		// Ensure topic is in the main topics set.
		s.client.ZAdd(ctx, tKey, redis.Z{
			Score:  float64(time.Now().UnixMilli()),
			Member: topic,
		})
		// Remove from tmp if present.
		s.client.ZRem(ctx, tTmpKey, topic)
		s.client.Del(ctx, iTagKey)
		return
	}

	// Check if we already tagged this topic as inactive.
	_, err := s.client.Get(ctx, iTagKey).Result()
	if err != nil {
		// First time seeing it inactive: move from topics to topics_tmp.
		score, err := s.client.ZScore(ctx, tKey, topic).Result()
		if err == nil {
			s.client.ZAdd(ctx, tTmpKey, redis.Z{Score: score, Member: topic})
		}
		s.client.ZRem(ctx, tKey, topic)
		// Set inactive tag with TTL.
		ttl := time.Duration(s.cfg.TopicScheduleSeconds*4) * time.Second
		s.client.Set(ctx, iTagKey, fmt.Sprintf("%d", time.Now().UnixMilli()), ttl)
		return
	}

	// Second time: fully remove from tmp.
	s.client.ZRem(ctx, tTmpKey, topic)
	s.client.Del(ctx, iTagKey)
}

func (sc *Scheduler) isTopicActive(ctx context.Context, ns, topic string) bool {
	s := sc.server

	// Check active tag.
	result, err := s.client.Get(ctx, activeTagKey(ns, topic)).Result()
	if err == nil && result != "" {
		ts, err := strconv.ParseInt(result, 10, 64)
		if err == nil {
			if time.Now().UnixMilli()-ts < s.cfg.TopicActiveTagTimeoutMillis {
				return true
			}
		}
	}

	// Check if any queue has data.
	wLen, _ := s.client.ZCard(ctx, waitingQueueKey(ns, topic)).Result()
	if wLen > 0 {
		return true
	}
	rLen, _ := s.client.LLen(ctx, readyQueueKey(ns, topic)).Result()
	if rLen > 0 {
		return true
	}
	aLen, _ := s.client.ZCard(ctx, ackQueueKey(ns, topic)).Result()
	return aLen > 0
}
