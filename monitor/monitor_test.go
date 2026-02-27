package monitor_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rockcookies/go-bolt/monitor"
)

func TestCounter_Increment(t *testing.T) {
	c := &monitor.Counter{}
	c.SendMsg.Add(5)
	c.PullMsg.Add(3)
	c.AckMsg.Add(2)

	snap := c.Snapshot()
	assert.Equal(t, int64(5), snap.SendMsg)
	assert.Equal(t, int64(3), snap.PullMsg)
	assert.Equal(t, int64(2), snap.AckMsg)
}

func TestCounter_SnapshotResets(t *testing.T) {
	c := &monitor.Counter{}
	c.SendMsg.Add(10)

	snap1 := c.Snapshot()
	assert.Equal(t, int64(10), snap1.SendMsg)

	// After snapshot, counter should be reset.
	snap2 := c.Snapshot()
	assert.Equal(t, int64(0), snap2.SendMsg)
}

func TestCounter_ConcurrentSafety(t *testing.T) {
	c := &monitor.Counter{}
	var wg sync.WaitGroup
	n := 1000

	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.SendMsg.Add(1)
		}()
	}

	wg.Wait()
	snap := c.Snapshot()
	assert.Equal(t, int64(n), snap.SendMsg)
}

func TestTimeGap_Record(t *testing.T) {
	g := &monitor.TimeGap{}
	g.Record(100)
	g.Record(200)
	g.Record(300)

	snap := g.Snapshot()
	assert.Equal(t, int64(3), snap.Count)
	assert.Equal(t, 200.0, snap.Avg)
	assert.Equal(t, int64(300), snap.Max)
}

func TestTimeGap_SnapshotResets(t *testing.T) {
	g := &monitor.TimeGap{}
	g.Record(100)

	snap1 := g.Snapshot()
	assert.Equal(t, int64(1), snap1.Count)

	snap2 := g.Snapshot()
	assert.Equal(t, int64(0), snap2.Count)
}

func TestMonitor_PerTopic(t *testing.T) {
	mon := monitor.NewMonitor(60)

	mon.IncrSendMsg("topic1")
	mon.IncrSendMsg("topic1")
	mon.IncrSendMsg("topic2")

	info1 := mon.GetTopicInfo("topic1")
	require.NotNil(t, info1)
	assert.Equal(t, int64(2), info1.Counter.SendMsg)

	info2 := mon.GetTopicInfo("topic2")
	require.NotNil(t, info2)
	assert.Equal(t, int64(1), info2.Counter.SendMsg)
}

func TestMonitor_GetTopicInfo_NotExists(t *testing.T) {
	mon := monitor.NewMonitor(60)
	info := mon.GetTopicInfo("nonexistent")
	assert.Nil(t, info)
}

func TestMonitor_GetTopicInfoList(t *testing.T) {
	mon := monitor.NewMonitor(60)

	mon.IncrSendMsg("topic1")
	mon.IncrSendMsg("topic2")
	mon.IncrPullMsg("topic3")

	infos := mon.GetTopicInfoList()
	assert.Len(t, infos, 3)
}

func TestMonitor_RecordTimeGaps(t *testing.T) {
	mon := monitor.NewMonitor(60)

	mon.RecordPullMsgTimeGap("topic1", 50)
	mon.RecordPullMsgTimeGap("topic1", 150)
	mon.RecordReadyQueueTimeGap("topic1", 10)
	mon.RecordReadyQueueTimeGap("topic1", 20)

	info := mon.GetTopicInfo("topic1")
	require.NotNil(t, info)
	assert.Equal(t, int64(2), info.PullMsgTimeGap.Count)
	assert.Equal(t, 100.0, info.PullMsgTimeGap.Avg)
	assert.Equal(t, int64(150), info.PullMsgTimeGap.Max)
	assert.Equal(t, int64(2), info.ReadyQueueTimeGap.Count)
}
