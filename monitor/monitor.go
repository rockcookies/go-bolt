package monitor

import (
	"sync"
	"time"
)

// TopicInfo holds monitoring data about a single topic.
type TopicInfo struct {
	Topic             string          `json:"topic"`
	Counter           CounterSnapshot `json:"counter"`
	PullMsgTimeGap    TimeGapSnapshot `json:"pullMsgTimeGap"`
	ReadyQueueTimeGap TimeGapSnapshot `json:"readyQueueTimeGap"`
}

// MonitorData holds the aggregated monitoring snapshot.
type MonitorData struct {
	Timestamp  int64       `json:"timestamp"`
	IntervalMs int64       `json:"intervalMs"`
	Topics     []TopicInfo `json:"topics"`
}

// Monitor manages per-topic counters and time gap stats.
type Monitor struct {
	intervalMs int64

	mu        sync.RWMutex
	counters  map[string]*Counter
	pullGaps  map[string]*TimeGap
	readyGaps map[string]*TimeGap
	lastData  *MonitorData

	done chan struct{}
}

// NewMonitor creates a new monitor with the given snapshot interval.
func NewMonitor(intervalSeconds int64) *Monitor {
	return &Monitor{
		intervalMs: intervalSeconds * 1000,
		counters:   make(map[string]*Counter),
		pullGaps:   make(map[string]*TimeGap),
		readyGaps:  make(map[string]*TimeGap),
		done:       make(chan struct{}),
	}
}

// Start launches the periodic snapshot goroutine.
// If wg is non-nil, it records the goroutine so callers can wait for it to finish.
func (m *Monitor) Start(wg *sync.WaitGroup) {
	if wg != nil {
		wg.Add(1)
	}
	go func() {
		if wg != nil {
			defer wg.Done()
		}
		ticker := time.NewTicker(time.Duration(m.intervalMs) * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-m.done:
				return
			case <-ticker.C:
				m.snapshot()
			}
		}
	}()
}

// Shutdown signals the background goroutine to stop.
func (m *Monitor) Shutdown() {
	close(m.done)
}

func (m *Monitor) getCounter(topic string) *Counter {
	m.mu.RLock()
	c, ok := m.counters[topic]
	m.mu.RUnlock()
	if ok {
		return c
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok = m.counters[topic]
	if ok {
		return c
	}
	c = &Counter{}
	m.counters[topic] = c
	return c
}

func (m *Monitor) getPullGap(topic string) *TimeGap {
	m.mu.RLock()
	g, ok := m.pullGaps[topic]
	m.mu.RUnlock()
	if ok {
		return g
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok = m.pullGaps[topic]
	if ok {
		return g
	}
	g = &TimeGap{}
	m.pullGaps[topic] = g
	return g
}

func (m *Monitor) getReadyGap(topic string) *TimeGap {
	m.mu.RLock()
	g, ok := m.readyGaps[topic]
	m.mu.RUnlock()
	if ok {
		return g
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok = m.readyGaps[topic]
	if ok {
		return g
	}
	g = &TimeGap{}
	m.readyGaps[topic] = g
	return g
}

// IncrSendMsg increments the send message counter for the given topic.
func (m *Monitor) IncrSendMsg(topic string) {
	m.getCounter(topic).SendMsg.Add(1)
}

// IncrPullMsg increments the pull message counter for the given topic.
func (m *Monitor) IncrPullMsg(topic string) {
	m.getCounter(topic).PullMsg.Add(1)
}

// IncrAckMsg increments the ack message counter for the given topic.
func (m *Monitor) IncrAckMsg(topic string) {
	m.getCounter(topic).AckMsg.Add(1)
}

// IncrDeleteMsg increments the delete message counter for the given topic.
func (m *Monitor) IncrDeleteMsg(topic string) {
	m.getCounter(topic).DeleteMsg.Add(1)
}

// IncrGetMsg increments the get message counter for the given topic.
func (m *Monitor) IncrGetMsg(topic string) {
	m.getCounter(topic).GetMsg.Add(1)
}

// IncrTriggerMsgReady increments the trigger-ready counter for the given topic.
func (m *Monitor) IncrTriggerMsgReady(topic string) {
	m.getCounter(topic).TriggerMsgReady.Add(1)
}

// IncrTriggerMsgEndLife increments the trigger-end-life counter for the given topic.
func (m *Monitor) IncrTriggerMsgEndLife(topic string) {
	m.getCounter(topic).TriggerMsgEndLife.Add(1)
}

// IncrTriggerMsgTimeout increments the trigger-timeout counter for the given topic.
func (m *Monitor) IncrTriggerMsgTimeout(topic string) {
	m.getCounter(topic).TriggerMsgTimeout.Add(1)
}

// RecordPullMsgTimeGap records a pull message time gap for the given topic.
func (m *Monitor) RecordPullMsgTimeGap(topic string, gap int64) {
	m.getPullGap(topic).Record(gap)
}

// RecordReadyQueueTimeGap records a ready queue time gap for the given topic.
func (m *Monitor) RecordReadyQueueTimeGap(topic string, gap int64) {
	m.getReadyGap(topic).Record(gap)
}

func (m *Monitor) snapshot() {
	m.mu.RLock()
	topics := make([]string, 0, len(m.counters))
	for t := range m.counters {
		topics = append(topics, t)
	}
	m.mu.RUnlock()

	topicInfos := make([]TopicInfo, 0, len(topics))
	for _, t := range topics {
		info := TopicInfo{
			Topic:   t,
			Counter: m.getCounter(t).Snapshot(),
		}

		m.mu.RLock()
		if pg, ok := m.pullGaps[t]; ok {
			info.PullMsgTimeGap = pg.Snapshot()
		}
		if rg, ok := m.readyGaps[t]; ok {
			info.ReadyQueueTimeGap = rg.Snapshot()
		}
		m.mu.RUnlock()

		topicInfos = append(topicInfos, info)
	}

	data := &MonitorData{
		Timestamp:  time.Now().UnixMilli(),
		IntervalMs: m.intervalMs,
		Topics:     topicInfos,
	}

	m.mu.Lock()
	m.lastData = data
	m.mu.Unlock()
}

// GetMonitorData returns the latest monitoring snapshot.
func (m *Monitor) GetMonitorData() *MonitorData {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.lastData
}

// GetTopicInfo returns the current (live) stats for a specific topic.
func (m *Monitor) GetTopicInfo(topic string) *TopicInfo {
	m.mu.RLock()
	c, cOK := m.counters[topic]
	pg, pgOK := m.pullGaps[topic]
	rg, rgOK := m.readyGaps[topic]
	m.mu.RUnlock()

	if !cOK && !pgOK && !rgOK {
		return nil
	}

	info := &TopicInfo{
		Topic: topic,
	}
	if cOK {
		info.Counter = c.Snapshot()
	}
	if pgOK {
		info.PullMsgTimeGap = pg.Snapshot()
	}
	if rgOK {
		info.ReadyQueueTimeGap = rg.Snapshot()
	}
	return info
}

// GetTopicInfoList returns live stats for all known topics.
func (m *Monitor) GetTopicInfoList() []TopicInfo {
	m.mu.RLock()
	seen := make(map[string]struct{})
	for t := range m.counters {
		seen[t] = struct{}{}
	}
	for t := range m.pullGaps {
		seen[t] = struct{}{}
	}
	for t := range m.readyGaps {
		seen[t] = struct{}{}
	}
	m.mu.RUnlock()

	infos := make([]TopicInfo, 0, len(seen))
	for t := range seen {
		if info := m.GetTopicInfo(t); info != nil {
			infos = append(infos, *info)
		}
	}
	return infos
}
