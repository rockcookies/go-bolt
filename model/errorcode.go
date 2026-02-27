package model

// ErrorCode represents the response error code.
type ErrorCode int

const (
	CodeSuccess    ErrorCode = 200
	CodeParamWrong ErrorCode = 400
	CodeNotExists  ErrorCode = 404
	// CodeInternalError is returned when an internal server error occurs.
	CodeInternalError ErrorCode = 500
	// CodeUnknown is an alias for CodeInternalError kept for backward compatibility.
	CodeUnknown ErrorCode = 500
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
	case CodeInternalError:
		return "UNKNOWN"
	default:
		return "UNKNOWN"
	}
}
