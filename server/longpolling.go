package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rockcookies/go-bolt/model"
)

// LongPollingTask represents a pending long-polling request waiting for messages.
type LongPollingTask struct {
	req      *model.PullRequest
	resultCh chan *model.PullResponse
	cancel   context.CancelFunc
	done     chan struct{}
}

// LongPollingExecutor manages long-polling requests using Go channels and Redis PubSub.
type LongPollingExecutor struct {
	server    *Server
	queueSize int

	mu     sync.Mutex
	queues map[string]chan *LongPollingTask // topic -> task channel

	stopCh chan struct{}
}

// NewLongPollingExecutor creates a new long polling executor.
func NewLongPollingExecutor(server *Server) *LongPollingExecutor {
	return &LongPollingExecutor{
		server:    server,
		queueSize: server.cfg.LongPollingTaskQueueSize,
		queues:    make(map[string]chan *LongPollingTask),
		stopCh:    make(chan struct{}),
	}
}

// Start begins listening for Redis PubSub ready notifications and starts the cleanup goroutine.
func (lp *LongPollingExecutor) Start(ctx context.Context) {
	channel := publishChannel(lp.server.cfg.Namespace)
	pubsub := lp.server.client.Subscribe(ctx, channel)

	// PubSub listener goroutine.
	go func() {
		defer pubsub.Close()
		ch := pubsub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case <-lp.stopCh:
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				lp.onMsgReady(ctx, msg)
			}
		}
	}()

	// Periodic cleanup goroutine.
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-lp.stopCh:
				return
			case <-ticker.C:
				lp.cleanup()
			}
		}
	}()
}

// Stop signals the long polling executor to stop.
func (lp *LongPollingExecutor) Stop() {
	close(lp.stopCh)
}

// LongPollingMsg handles a long-polling request. It first tries an immediate pull,
// and if no messages are available, blocks until a message arrives or the timeout expires.
func (lp *LongPollingExecutor) LongPollingMsg(ctx context.Context, req *model.PullRequest, timeoutMs int64) *model.PullResponse {
	// Try immediate pull first.
	resp := lp.server.PullMsg(ctx, req)
	if resp.Code == model.CodeSuccess && len(resp.DelayMsgList) > 0 {
		return resp
	}

	if timeoutMs <= 0 {
		timeoutMs = lp.server.cfg.LongPollingTimeoutMillis
	}

	timeoutCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	task := &LongPollingTask{
		req:      req,
		resultCh: make(chan *model.PullResponse, 1),
		cancel:   cancel,
		done:     make(chan struct{}),
	}

	// Enqueue the task.
	queue := lp.getOrCreateQueue(req.Topic)
	select {
	case queue <- task:
		// Successfully enqueued.
	default:
		// Queue full, return empty immediately.
		cancel()
		return &model.PullResponse{Code: model.CodeSuccess}
	}

	// Block until result or timeout.
	select {
	case result := <-task.resultCh:
		cancel()
		return result
	case <-timeoutCtx.Done():
		close(task.done)
		return &model.PullResponse{Code: model.CodeSuccess}
	}
}

func (lp *LongPollingExecutor) getOrCreateQueue(topic string) chan *LongPollingTask {
	lp.mu.Lock()
	defer lp.mu.Unlock()

	q, ok := lp.queues[topic]
	if !ok {
		q = make(chan *LongPollingTask, lp.queueSize)
		lp.queues[topic] = q
	}
	return q
}

func (lp *LongPollingExecutor) onMsgReady(ctx context.Context, msg *redis.Message) {
	var payload struct {
		Topic string `json:"topic"`
	}
	if err := json.Unmarshal([]byte(msg.Payload), &payload); err != nil {
		slog.Error("long polling: failed to unmarshal ready event", "error", err)
		return
	}

	if payload.Topic == "" {
		return
	}

	lp.mu.Lock()
	queue, ok := lp.queues[payload.Topic]
	lp.mu.Unlock()
	if !ok {
		return
	}

	// Drain pending tasks for this topic while there are ready messages.
	for {
		if !lp.server.HasReadyMsg(ctx, payload.Topic) {
			return
		}

		var task *LongPollingTask
		select {
		case task = <-queue:
		default:
			return // No waiting tasks.
		}

		// Check if the task is already done (timed out).
		select {
		case <-task.done:
			continue // Skip timed-out task, try next.
		default:
		}

		// Try to pull messages for this task.
		resp := lp.server.PullMsg(ctx, task.req)
		select {
		case task.resultCh <- resp:
			// Successfully delivered.
		default:
			// Channel already full or task gone.
		}
	}
}

// cleanup removes stale/empty topic queues.
func (lp *LongPollingExecutor) cleanup() {
	lp.mu.Lock()
	defer lp.mu.Unlock()

	for topic, queue := range lp.queues {
		if len(queue) == 0 {
			delete(lp.queues, topic)
		}
	}
}
