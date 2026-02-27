package model

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMsgStatus_Values(t *testing.T) {
	assert.Equal(t, DelayMsgStatus(1), StatusWaiting)
	assert.Equal(t, DelayMsgStatus(2), StatusReady)
	assert.Equal(t, DelayMsgStatus(3), StatusConsuming)
	assert.Equal(t, DelayMsgStatus(4), StatusConsumeOK)
	assert.Equal(t, DelayMsgStatus(5), StatusExpire)
	assert.Equal(t, DelayMsgStatus(6), StatusRetryExhaust)
	assert.Equal(t, DelayMsgStatus(7), StatusDelete)
}

func TestMsgStatus_IsEndLife(t *testing.T) {
	tests := []struct {
		status  DelayMsgStatus
		endLife bool
	}{
		{StatusWaiting, false},
		{StatusReady, false},
		{StatusConsuming, false},
		{StatusConsumeOK, true},
		{StatusExpire, true},
		{StatusRetryExhaust, true},
		{StatusDelete, true},
	}

	for _, tt := range tests {
		t.Run(tt.status.String(), func(t *testing.T) {
			assert.Equal(t, tt.endLife, tt.status.IsEndLife())
		})
	}
}

func TestMsgStatus_String(t *testing.T) {
	assert.Equal(t, "WAITING", StatusWaiting.String())
	assert.Equal(t, "READY", StatusReady.String())
	assert.Equal(t, "CONSUMING", StatusConsuming.String())
	assert.Equal(t, "CONSUME_OK", StatusConsumeOK.String())
	assert.Equal(t, "EXPIRE", StatusExpire.String())
	assert.Equal(t, "RETRY_EXHAUST", StatusRetryExhaust.String())
	assert.Equal(t, "DELETE", StatusDelete.String())
	assert.Equal(t, "UNKNOWN", DelayMsgStatus(99).String())
}

func TestErrorCode_Values(t *testing.T) {
	assert.Equal(t, ErrorCode(200), CodeSuccess)
	assert.Equal(t, ErrorCode(400), CodeParamWrong)
	assert.Equal(t, ErrorCode(404), CodeNotExists)
	assert.Equal(t, ErrorCode(500), CodeUnknown)
}

func TestErrorCode_String(t *testing.T) {
	assert.Equal(t, "SUCCESS", CodeSuccess.String())
	assert.Equal(t, "PARAM_WRONG", CodeParamWrong.String())
	assert.Equal(t, "NOT_EXISTS", CodeNotExists.String())
	assert.Equal(t, "UNKNOWN", CodeUnknown.String())
	assert.Equal(t, "UNKNOWN", ErrorCode(999).String())
}
