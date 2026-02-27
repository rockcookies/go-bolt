package model

// DelayMsg represents a delay queue message.
type DelayMsg struct {
	Topic       string         `json:"topic"`
	MsgID       string         `json:"msgId"`
	Msg         string         `json:"msg"`
	ProduceTime int64          `json:"produceTime"`
	TriggerTime int64          `json:"triggerTime"`
	ExpireTime  int64          `json:"expireTime"`
	MaxRetry    int            `json:"maxRetry"`
	Retry       int            `json:"retry"`
	Status      DelayMsgStatus `json:"status"`
}
