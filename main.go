package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rockcookies/go-bolt/config"
	"github.com/rockcookies/go-bolt/handler"
	"github.com/rockcookies/go-bolt/monitor"
	"github.com/rockcookies/go-bolt/server"
)

func main() {
	cfg := config.DefaultConfig()

	redisAddr := envOr("REDIS_ADDR", "127.0.0.1:6379")
	redisPassword := envOr("REDIS_PASSWORD", "")
	listenAddr := envOr("LISTEN_ADDR", ":8080")

	client := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		Password: redisPassword,
	})

	// Verify Redis connectivity.
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		slog.Error("failed to connect to Redis", "addr", redisAddr, "error", err)
		os.Exit(1)
	}
	slog.Info("connected to Redis", "addr", redisAddr)

	mon := monitor.NewMonitor(cfg.MonitorIntervalSeconds)
	srv := server.NewServer(client, cfg, mon)
	scheduler := server.NewScheduler(srv)
	lp := server.NewLongPollingExecutor(srv)

	// Start background components.
	stopCh := make(chan struct{})
	mon.Start(stopCh)
	srv.Start(ctx)
	scheduler.Start(ctx)
	lp.Start(ctx)

	// Register HTTP handlers.
	mux := http.NewServeMux()
	h := handler.NewHandler(srv, lp, mon)
	h.Register(mux)

	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Start HTTP server.
	go func() {
		slog.Info("delay queue server started", "addr", listenAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server error", "error", err)
			os.Exit(1)
		}
	}()

	// Graceful shutdown.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	slog.Info("shutting down...")
	close(stopCh)
	scheduler.Stop()
	lp.Stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		slog.Error("HTTP server shutdown error", "error", err)
	}

	if err := client.Close(); err != nil {
		slog.Error("Redis client close error", "error", err)
	}

	fmt.Println("server stopped")
}

func envOr(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}
