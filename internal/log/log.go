// Package log defines the logging interface used throughout go-bolt and
// provides a default implementation backed by the standard library's log/slog.
package log

import (
	"context"
	"log/slog"
)

// Logger is the logging interface consumed by all go-bolt components.
// Callers inject a concrete implementation via constructor parameters.
// The default implementation (DefaultLogger) delegates to log/slog.
type Logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

// defaultLogger wraps log/slog to satisfy the Logger interface.
type defaultLogger struct {
	logger *slog.Logger
}

// NewDefaultLogger returns a Logger backed by log/slog's default handler.
func NewDefaultLogger() Logger {
	return &defaultLogger{logger: slog.Default()}
}

func (l *defaultLogger) Debug(msg string, args ...any) {
	l.logger.DebugContext(context.Background(), msg, args...)
}

func (l *defaultLogger) Info(msg string, args ...any) {
	l.logger.InfoContext(context.Background(), msg, args...)
}

func (l *defaultLogger) Warn(msg string, args ...any) {
	l.logger.WarnContext(context.Background(), msg, args...)
}

func (l *defaultLogger) Error(msg string, args ...any) {
	l.logger.ErrorContext(context.Background(), msg, args...)
}
