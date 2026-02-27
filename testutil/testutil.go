package testutil

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rockcookies/go-bolt/config"
	ibroker "github.com/rockcookies/go-bolt/internal/broker"
	"github.com/rockcookies/go-bolt/monitor"
	"github.com/rockcookies/go-bolt/server"
)

// Env holds all components needed for testing.
type Env struct {
	Mini    *miniredis.Miniredis
	Client  redis.UniversalClient
	Config  *config.Config
	Monitor *monitor.Monitor
	Server  *server.Server
	Broker  ibroker.Broker
}

// SetupTestServer creates a full test environment with miniredis.
func SetupTestServer(t *testing.T) *Env {
	return SetupTestServerWithConfig(t, nil)
}

// SetupTestServerWithConfig creates a test environment with custom config.
func SetupTestServerWithConfig(t *testing.T, cfg *config.Config) *Env {
	t.Helper()

	mini := miniredis.RunT(t)

	client := redis.NewClient(&redis.Options{
		Addr: mini.Addr(),
	})
	t.Cleanup(func() {
		client.Close()
	})

	if cfg == nil {
		cfg = config.DefaultConfig()
		// Use shorter timeouts for tests.
		cfg.EndLifeMsgExpireMillis = 5_000
		cfg.AckTimeoutMillis = 1_000
		cfg.TopicActiveTagTimeoutMillis = 5_000
		cfg.MsgScheduleMillis = 50
		cfg.TopicScheduleSeconds = 5
		cfg.MonitorIntervalSeconds = 1
		cfg.LongPollingTimeoutMillis = 2_000
	}

	mon := monitor.NewMonitor(cfg.MonitorIntervalSeconds)
	b := ibroker.NewRDB(client, cfg.Namespace)
	srv := server.NewServer(client, cfg, mon)

	return &Env{
		Mini:    mini,
		Client:  client,
		Config:  cfg,
		Monitor: mon,
		Server:  srv,
		Broker:  b,
	}
}
