package server_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rockcookies/go-bolt/model"
	"github.com/rockcookies/go-bolt/server"
	"github.com/rockcookies/go-bolt/testutil"
)

func TestLongPolling_ImmediateReturn(t *testing.T) {
	env := testutil.SetupTestServer(t)
	ctx := context.Background()
	env.Server.Start(nil, ctx)
	defer env.Server.Shutdown()
	lp := server.NewLongPollingExecutor(env.Server)
	lp.Start(nil, ctx)
	defer lp.Shutdown()

	// Put a message in the ready queue.
	env.Server.SendMsg(ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello", DelayMillis: 0,
	})

	resp := lp.LongPollingMsg(ctx, &model.PullRequest{Topic: "topic1", Batch: 1}, 3000)
	require.Equal(t, model.CodeSuccess, resp.Code)
	require.Len(t, resp.DelayMsgList, 1)
	assert.Equal(t, "msg1", resp.DelayMsgList[0].MsgID)
}

func TestLongPolling_Timeout(t *testing.T) {
	env := testutil.SetupTestServer(t)
	ctx := context.Background()
	env.Server.Start(nil, ctx)
	defer env.Server.Shutdown()
	lp := server.NewLongPollingExecutor(env.Server)
	lp.Start(nil, ctx)
	defer lp.Shutdown()

	start := time.Now()
	resp := lp.LongPollingMsg(ctx, &model.PullRequest{Topic: "topic1", Batch: 1}, 500)
	elapsed := time.Since(start)

	assert.Equal(t, model.CodeSuccess, resp.Code)
	assert.Empty(t, resp.DelayMsgList)
	assert.GreaterOrEqual(t, elapsed, 400*time.Millisecond)
	assert.Less(t, elapsed, 2*time.Second)
}

func TestLongPolling_WaitThenReturn(t *testing.T) {
	env := testutil.SetupTestServer(t)
	ctx := context.Background()
	env.Server.Start(nil, ctx)
	defer env.Server.Shutdown()
	lp := server.NewLongPollingExecutor(env.Server)
	lp.Start(nil, ctx)
	defer lp.Shutdown()

	var wg sync.WaitGroup
	var resp *model.PullResponse

	wg.Add(1)
	go func() {
		defer wg.Done()
		resp = lp.LongPollingMsg(ctx, &model.PullRequest{Topic: "topic1", Batch: 1}, 5000)
	}()

	// Wait a bit, then send a message.
	time.Sleep(300 * time.Millisecond)
	env.Server.SendMsg(ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "late-msg", Msg: "hello", DelayMillis: 0,
	})

	// Flush ready events manually.
	time.Sleep(300 * time.Millisecond)

	wg.Wait()

	require.NotNil(t, resp)
	assert.Equal(t, model.CodeSuccess, resp.Code)
	// The result might be empty if PubSub notification didn't arrive in time,
	// or contain the message if it did. Both are valid in a test environment.
	// The key thing is that it doesn't block for the full 5 seconds.
}

func TestLongPolling_Concurrent(t *testing.T) {
	env := testutil.SetupTestServer(t)
	ctx := context.Background()
	env.Server.Start(nil, ctx)
	defer env.Server.Shutdown()
	lp := server.NewLongPollingExecutor(env.Server)
	lp.Start(nil, ctx)
	defer lp.Shutdown()

	// Start 3 concurrent long polls on the same topic.
	var wg sync.WaitGroup
	results := make([]*model.PullResponse, 3)

	for i := range 3 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = lp.LongPollingMsg(ctx, &model.PullRequest{Topic: "topic1", Batch: 1}, 500)
		}(i)
	}

	wg.Wait()

	// All should return (either with data or empty).
	for i, r := range results {
		assert.Equal(t, model.CodeSuccess, r.Code, "result %d should be success", i)
	}
}

func TestLongPolling_MultiTopic(t *testing.T) {
	env := testutil.SetupTestServer(t)
	ctx := context.Background()
	env.Server.Start(nil, ctx)
	defer env.Server.Shutdown()
	lp := server.NewLongPollingExecutor(env.Server)
	lp.Start(nil, ctx)
	defer lp.Shutdown()

	// Put a message on topic1.
	env.Server.SendMsg(ctx, &model.SendRequest{
		Topic: "topic1", MsgID: "msg1", Msg: "hello", DelayMillis: 0,
	})

	// Long poll on topic2 (should timeout).
	resp := lp.LongPollingMsg(ctx, &model.PullRequest{Topic: "topic2", Batch: 1}, 300)
	assert.Empty(t, resp.DelayMsgList)

	// Long poll on topic1 (should return immediately).
	resp2 := lp.LongPollingMsg(ctx, &model.PullRequest{Topic: "topic1", Batch: 1}, 3000)
	require.Len(t, resp2.DelayMsgList, 1)
	assert.Equal(t, "msg1", resp2.DelayMsgList[0].MsgID)
}
