package model

// SendRequest is the request for sending a delay message.
type SendRequest struct {
	Topic       string `json:"topic"`
	MsgID       string `json:"msgId,omitempty"`
	Msg         string `json:"msg"`
	DelayMillis int64  `json:"delayMillis"`
	TTLMillis   int64  `json:"ttlMillis"`
	MaxRetry    int    `json:"maxRetry"`
}

// PullRequest is the request for pulling messages.
type PullRequest struct {
	Topic            string `json:"topic"`
	AckTimeoutMillis int64  `json:"ackTimeoutMillis"`
	Batch            int    `json:"batch"`
}

// LongPollingRequest is the request for long polling messages.
type LongPollingRequest struct {
	Topic                string `json:"topic"`
	AckTimeoutMillis     int64  `json:"ackTimeoutMillis"`
	Batch                int    `json:"batch"`
	LongPollingTimeoutMs int64  `json:"longPollingTimeoutMillis"`
}

// AckRequest is the request for acknowledging a message.
type AckRequest struct {
	Topic string `json:"topic"`
	MsgID string `json:"msgId"`
	Ack   bool   `json:"ack"`
}

// DeleteRequest is the request for deleting a message.
type DeleteRequest struct {
	Topic   string `json:"topic"`
	MsgID   string `json:"msgId"`
	Release bool   `json:"release"`
}

// GetRequest is the request for getting a message.
type GetRequest struct {
	Topic string `json:"topic"`
	MsgID string `json:"msgId"`
}
