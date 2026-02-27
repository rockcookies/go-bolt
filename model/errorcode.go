package model

// ErrorCode represents the response error code.
type ErrorCode int

const (
	CodeSuccess    ErrorCode = 200
	CodeParamWrong ErrorCode = 400
	CodeNotExists  ErrorCode = 404
	CodeUnknown    ErrorCode = 500
)

// String returns a human-readable name for the error code.
func (c ErrorCode) String() string {
	switch c {
	case CodeSuccess:
		return "SUCCESS"
	case CodeParamWrong:
		return "PARAM_WRONG"
	case CodeNotExists:
		return "NOT_EXISTS"
	case CodeUnknown:
		return "UNKNOWN"
	default:
		return "UNKNOWN"
	}
}
