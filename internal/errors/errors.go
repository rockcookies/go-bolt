// Package errors provides structured error types for go-bolt.
//
// Usage:
//
//	return errors.E(errors.Op("server.SendMsg"), errors.Internal, err)
package errors

import (
	"errors"
	"fmt"
)

// Op identifies the operation that failed, e.g. "server.SendMsg".
type Op string

// Code classifies the error kind.
type Code uint8

const (
	// Other is an unclassified error. Code is set to this if no code is specified.
	Other Code = iota
	// Internal is an unexpected internal error.
	Internal
	// NotFound means the requested resource was not found.
	NotFound
	// FailedPrecondition means an operation was attempted in an invalid state.
	FailedPrecondition
)

// Error is the type that implements the error interface.
// It contains a number of fields, each of which is optional.
// The only required field is the embedded error.
type Error struct {
	// Op is the operation being performed, e.g. "server.SendMsg".
	Op Op
	// Code classifies the error.
	Code Code
	// Err is the underlying error that triggered this one.
	Err error
}

// E creates a new Error. Arguments can be supplied in any order and are
// interpreted by type: Op, Code, error. The only requirement is that
// at least one argument of type error must be supplied.
func E(args ...any) error {
	e := &Error{}
	for _, arg := range args {
		switch v := arg.(type) {
		case Op:
			e.Op = v
		case Code:
			e.Code = v
		case error:
			e.Err = v
		case string:
			e.Err = errors.New(v)
		default:
			panic(fmt.Sprintf("errors.E: unsupported argument type %T", arg))
		}
	}
	return e
}

// Error implements the error interface.
func (e *Error) Error() string {
	if e.Op == "" {
		return e.Err.Error()
	}
	if e.Err == nil {
		return string(e.Op)
	}
	return string(e.Op) + ": " + e.Err.Error()
}

// Unwrap allows errors.Is / errors.As to unwrap through the chain.
func (e *Error) Unwrap() error {
	return e.Err
}

// Is reports whether target matches this error by code.
func Is(err error, code Code) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Code == code
	}
	return false
}

// GetCode returns the Code field of the first *Error in the chain.
func GetCode(err error) Code {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return Other
}

// New creates a plain error (delegates to stdlib errors.New).
func New(text string) error { return errors.New(text) }

// Unwrap returns the result of calling Unwrap on err (stdlib delegate).
func Unwrap(err error) error { return errors.Unwrap(err) }
