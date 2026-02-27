package model

// DelayMsgStatus represents the lifecycle status of a delay message.
type DelayMsgStatus int

const (
	StatusWaiting      DelayMsgStatus = 1 // Waiting for trigger time.
	StatusReady        DelayMsgStatus = 2 // Trigger time reached, waiting to be consumed.
	StatusConsuming    DelayMsgStatus = 3 // Being consumed, ack not yet received.
	StatusConsumeOK    DelayMsgStatus = 4 // Successfully consumed (ack received).
	StatusExpire       DelayMsgStatus = 5 // Expired without ever being consumed.
	StatusRetryExhaust DelayMsgStatus = 6 // Retries exhausted or TTL exceeded after consumption.
	StatusDelete       DelayMsgStatus = 7 // Actively deleted.
)

// IsEndLife returns true if the message has reached a terminal state.
func (s DelayMsgStatus) IsEndLife() bool {
	switch s {
	case StatusConsumeOK, StatusExpire, StatusRetryExhaust, StatusDelete:
		return true
	default:
		return false
	}
}

// String returns a human-readable name for the status.
func (s DelayMsgStatus) String() string {
	switch s {
	case StatusWaiting:
		return "WAITING"
	case StatusReady:
		return "READY"
	case StatusConsuming:
		return "CONSUMING"
	case StatusConsumeOK:
		return "CONSUME_OK"
	case StatusExpire:
		return "EXPIRE"
	case StatusRetryExhaust:
		return "RETRY_EXHAUST"
	case StatusDelete:
		return "DELETE"
	default:
		return "UNKNOWN"
	}
}
