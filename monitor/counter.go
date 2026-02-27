package monitor

import "sync/atomic"

// Counter tracks per-topic operation counts using atomic operations.
type Counter struct {
	SendMsg           atomic.Int64
	PullMsg           atomic.Int64
	AckMsg            atomic.Int64
	DeleteMsg         atomic.Int64
	GetMsg            atomic.Int64
	TriggerMsgReady   atomic.Int64
	TriggerMsgEndLife atomic.Int64
	TriggerMsgTimeout atomic.Int64
}

// CounterSnapshot is a point-in-time snapshot of a Counter.
type CounterSnapshot struct {
	SendMsg           int64 `json:"sendMsg"`
	PullMsg           int64 `json:"pullMsg"`
	AckMsg            int64 `json:"ackMsg"`
	DeleteMsg         int64 `json:"deleteMsg"`
	GetMsg            int64 `json:"getMsg"`
	TriggerMsgReady   int64 `json:"triggerMsgReady"`
	TriggerMsgEndLife int64 `json:"triggerMsgEndLife"`
	TriggerMsgTimeout int64 `json:"triggerMsgTimeout"`
}

// Snapshot returns the current counter values and resets them.
func (c *Counter) Snapshot() CounterSnapshot {
	return CounterSnapshot{
		SendMsg:           c.SendMsg.Swap(0),
		PullMsg:           c.PullMsg.Swap(0),
		AckMsg:            c.AckMsg.Swap(0),
		DeleteMsg:         c.DeleteMsg.Swap(0),
		GetMsg:            c.GetMsg.Swap(0),
		TriggerMsgReady:   c.TriggerMsgReady.Swap(0),
		TriggerMsgEndLife: c.TriggerMsgEndLife.Swap(0),
		TriggerMsgTimeout: c.TriggerMsgTimeout.Swap(0),
	}
}
