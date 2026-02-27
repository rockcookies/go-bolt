package server

import (
"context"
"encoding/json"
"sync"
"time"

"github.com/rockcookies/go-bolt/config"
ibroker "github.com/rockcookies/go-bolt/internal/broker"
ilog "github.com/rockcookies/go-bolt/internal/log"
"github.com/rockcookies/go-bolt/model"
"github.com/redis/go-redis/v9"
)

// LongPollingTask represents a pending long-polling request waiting for messages.
type LongPollingTask struct {
req      *model.PullRequest
resultCh chan *model.PullResponse
cancel   context.CancelFunc
done     chan struct{}
}

// LongPollingParams contains all dependencies required by LongPollingExecutor.
type LongPollingParams struct {
Broker ibroker.Broker
Config *config.Config
Logger ilog.Logger
Server *Server
}

// LongPollingExecutor manages long-polling requests using Go channels and Redis PubSub.
type LongPollingExecutor struct {
broker    ibroker.Broker
cfg       *config.Config
logger    ilog.Logger
server    *Server
queueSize int

mu     sync.Mutex
queues map[string]chan *LongPollingTask // topic -> task channel
}

// NewLongPollingExecutor creates a new long polling executor.
func NewLongPollingExecutor(server *Server) *LongPollingExecutor {
return NewLongPollingExecutorWithParams(LongPollingParams{
Broker: server.Broker(),
Config: server.Config(),
Logger: server.logger,
Server: server,
})
}

// NewLongPollingExecutorWithParams creates a LongPollingExecutor with explicit dependency injection.
func NewLongPollingExecutorWithParams(p LongPollingParams) *LongPollingExecutor {
if p.Logger == nil {
p.Logger = ilog.NewDefaultLogger()
}
return &LongPollingExecutor{
broker:    p.Broker,
cfg:       p.Config,
logger:    p.Logger,
server:    p.Server,
queueSize: p.Config.LongPollingTaskQueueSize,
queues:    make(map[string]chan *LongPollingTask),
}
}

// Start begins listening for Redis PubSub ready notifications and starts the cleanup goroutine.
// If wg is non-nil each goroutine registers itself so callers can wait for completion.
func (lp *LongPollingExecutor) Start(wg *sync.WaitGroup, ctx context.Context) {
pubsub := lp.broker.Subscribe(ctx)

// PubSub listener goroutine.
if wg != nil {
wg.Add(1)
}
go func() {
if wg != nil {
defer wg.Done()
}
defer pubsub.Close()
ch := pubsub.Channel()
for {
select {
case <-ctx.Done():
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
if wg != nil {
wg.Add(1)
}
go func() {
if wg != nil {
defer wg.Done()
}
ticker := time.NewTicker(1 * time.Second)
defer ticker.Stop()
for {
select {
case <-ctx.Done():
return
case <-ticker.C:
lp.cleanup()
}
}
}()
}

// Shutdown is a no-op for LongPollingExecutor; goroutines exit when the context
// passed to Start is cancelled. Kept for API consistency with other components.
func (lp *LongPollingExecutor) Shutdown() {}

// LongPollingMsg handles a long-polling request. It first tries an immediate pull,
// and if no messages are available, blocks until a message arrives or the timeout expires.
func (lp *LongPollingExecutor) LongPollingMsg(ctx context.Context, req *model.PullRequest, timeoutMs int64) *model.PullResponse {
// Try immediate pull first.
resp := lp.server.PullMsg(ctx, req)
if resp.Code == model.CodeSuccess && len(resp.DelayMsgList) > 0 {
return resp
}

if timeoutMs <= 0 {
timeoutMs = lp.cfg.LongPollingTimeoutMillis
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
lp.logger.Error("long polling: failed to unmarshal ready event", "error", err)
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
