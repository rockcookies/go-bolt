package model

// SendResponse is the response for sending a delay message.
type SendResponse struct {
	Code     ErrorCode `json:"code"`
	Msg      string    `json:"msg,omitempty"`
	DelayMsg *DelayMsg `json:"delayMsg,omitempty"`
}

// PullResponse is the response for pulling messages.
type PullResponse struct {
	Code         ErrorCode   `json:"code"`
	Msg          string      `json:"msg,omitempty"`
	DelayMsgList []*DelayMsg `json:"delayMsgList,omitempty"`
}

// AckResponse is the response for acknowledging a message.
type AckResponse struct {
	Code ErrorCode `json:"code"`
	Msg  string    `json:"msg,omitempty"`
}

// DeleteResponse is the response for deleting a message.
type DeleteResponse struct {
	Code ErrorCode `json:"code"`
	Msg  string    `json:"msg,omitempty"`
}

// GetResponse is the response for getting a message.
type GetResponse struct {
	Code     ErrorCode `json:"code"`
	Msg      string    `json:"msg,omitempty"`
	DelayMsg *DelayMsg `json:"delayMsg,omitempty"`
}
