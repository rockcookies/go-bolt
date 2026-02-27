package main

import (
"log/slog"
"os"

"github.com/redis/go-redis/v9"
"github.com/rockcookies/go-bolt/app"
"github.com/rockcookies/go-bolt/config"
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

application := app.NewApplication(client, cfg)
if err := application.Run(listenAddr); err != nil {
slog.Error("application error", "error", err)
os.Exit(1)
}
}

func envOr(key, defaultVal string) string {
if v := os.Getenv(key); v != "" {
return v
}
return defaultVal
}
