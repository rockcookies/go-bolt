// Package app provides the top-level Application type that owns the full
// lifecycle of all go-bolt components.
//
// Usage:
//
//	app := app.NewApplication(client, cfg)
//	if err := app.Run(); err != nil {
//	    log.Fatal(err)
//	}
package app

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rockcookies/go-bolt/config"
	"github.com/rockcookies/go-bolt/handler"
	ilog "github.com/rockcookies/go-bolt/internal/log"
	"github.com/rockcookies/go-bolt/monitor"
	"github.com/rockcookies/go-bolt/server"
)

// Application status constants (values stored in Application.status).
const (
	statusNew      int32 = iota
	statusActive         // components are running
	statusStopping       // shutdown in progress
	statusStopped        // fully stopped
)

// Application orchestrates all go-bolt components and manages their lifecycle.
// It is the single entry point that replaces the ad-hoc setup in main.go.
type Application struct {
	cfg    *config.Config
	logger ilog.Logger

	// Components.
	client    redis.UniversalClient
	mon       *monitor.Monitor
	srv       *server.Server
	scheduler *server.Scheduler
	lp        *server.LongPollingExecutor

	// HTTP server — set by Run / RunWithMux.
	httpServer *http.Server

	// Lifecycle.
	wg     sync.WaitGroup
	cancel context.CancelFunc
	status atomic.Int32
}

// NewApplication creates a configured Application.
// cfg may be nil, in which case config.DefaultConfig() is used.
func NewApplication(client redis.UniversalClient, cfg *config.Config) *Application {
	if cfg == nil {
		cfg = config.DefaultConfig()
	}
	logger := ilog.NewDefaultLogger()
	mon := monitor.NewMonitor(cfg.MonitorIntervalSeconds)
	srv := server.NewServer(client, cfg, mon)
	sched := server.NewScheduler(srv)
	lp := server.NewLongPollingExecutor(srv)

	return &Application{
		cfg:       cfg,
		logger:    logger,
		client:    client,
		mon:       mon,
		srv:       srv,
		scheduler: sched,
		lp:        lp,
	}
}

// Server returns the core delay-queue server (for HTTP handler wiring).
func (a *Application) Server() *server.Server { return a.srv }

// LongPollingExecutor returns the long-polling executor (for HTTP handler wiring).
func (a *Application) LongPollingExecutor() *server.LongPollingExecutor { return a.lp }

// Monitor returns the monitor (for HTTP handler wiring).
func (a *Application) Monitor() *monitor.Monitor { return a.mon }

// Start boots all background components.
// Returns an error if the Application has already been started or stopped.
func (a *Application) Start() error {
	if !a.status.CompareAndSwap(statusNew, statusActive) {
		return fmt.Errorf("application already started or stopped")
	}

	ctx, cancel := context.WithCancel(context.Background())
	a.cancel = cancel

	// Start in dependency order: monitor first, then server, scheduler, lp.
	a.mon.Start(&a.wg)
	a.srv.Start(&a.wg, ctx)
	a.scheduler.Start(&a.wg, ctx)
	a.lp.Start(&a.wg, ctx)

	a.logger.Info("all components started")
	return nil
}

// Shutdown gracefully stops all components in reverse dependency order.
// It waits up to cfg.ShutdownTimeoutSeconds for goroutines to finish.
func (a *Application) Shutdown() {
	if !a.status.CompareAndSwap(statusActive, statusStopping) {
		return // already stopping or stopped
	}
	defer a.status.Store(statusStopped)

	a.logger.Info("shutdown initiated")

	// Cancel the shared context — this signals all goroutines to exit.
	if a.cancel != nil {
		a.cancel()
	}

	// Drain the scheduler's worker pool before waiting on the wg.
	a.scheduler.Shutdown()
	// LongPollingExecutor.Shutdown is a no-op; included for consistency.
	a.lp.Shutdown()
	// Server.Shutdown flushes any pending ready events.
	a.srv.Shutdown()

	// Wait for all tracked goroutines with a timeout.
	done := make(chan struct{})
	go func() {
		a.wg.Wait()
		close(done)
	}()

	timeout := time.Duration(a.cfg.ShutdownTimeoutSeconds) * time.Second
	select {
	case <-done:
		a.logger.Info("all goroutines exited cleanly")
	case <-time.After(timeout):
		a.logger.Warn("shutdown timeout: some goroutines may still be running",
			"timeout", timeout)
	}

	// Monitor doesn't participate in the context-based shutdown (uses its own
	// done channel). Shut it down last so it can emit a final snapshot.
	a.mon.Shutdown()

	a.logger.Info("shutdown complete")
}

// Run starts the application, registers HTTP handlers on mux, starts the HTTP
// server on addr, then blocks until SIGINT/SIGTERM is received. It performs a
// graceful shutdown before returning. Returns non-nil only on HTTP startup errors.
func (a *Application) Run(addr string) error {
	if err := a.Start(); err != nil {
		return err
	}

	mux := http.NewServeMux()
	h := handler.NewHandler(a.srv, a.lp, a.mon)
	h.Register(mux)

	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	a.httpServer = httpSrv

	errCh := make(chan error, 1)
	go func() {
		a.logger.Info("HTTP server listening", "addr", addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()

	// Wait for OS signal or HTTP error.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		a.logger.Info("signal received, shutting down", "signal", sig)
	case err := <-errCh:
		a.logger.Error("HTTP server error", "error", err)
		a.Shutdown()
		return err
	}

	// Gracefully stop HTTP server first.
	httpCtx, httpCancel := context.WithTimeout(context.Background(),
		time.Duration(a.cfg.ShutdownTimeoutSeconds)*time.Second)
	defer httpCancel()
	if err := httpSrv.Shutdown(httpCtx); err != nil {
		a.logger.Error("HTTP server shutdown error", "error", err)
	}

	// Then stop all background components.
	a.Shutdown()

	// Close Redis last.
	if err := a.client.Close(); err != nil {
		a.logger.Error("Redis client close error", "error", err)
	}

	return nil
}
