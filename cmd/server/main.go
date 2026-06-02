package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/venkatayedupati/cicd-engine/internal/api"
	"github.com/venkatayedupati/cicd-engine/internal/api/handlers"
	"github.com/venkatayedupati/cicd-engine/internal/db"
	dockerexecutor "github.com/venkatayedupati/cicd-engine/internal/docker"
	"github.com/venkatayedupati/cicd-engine/internal/logs"
	"github.com/venkatayedupati/cicd-engine/internal/runner"
)

func main() {
	ctx := context.Background()

	store, cleanup := buildStore(ctx)
	defer cleanup()

	hub := logs.NewHub()
	buffer := buildBuffer()
	executor := buildExecutor()

	runEngine := runner.New(store, executor, hub, buffer, runner.Config{
		MaxRuns:       envInt("MAX_RUNS", 10),
		MaxSteps:      envInt("MAX_STEPS_PER_RUN", 5),
		QueueSize:     envInt("RUN_QUEUE_SIZE", 50),
		WorkspaceRoot: envString("WORKSPACE_ROOT", "/tmp/cicd-engine-workspaces"),
	})
	runEngine.Start(ctx)

	handler := &handlers.Handler{
		Store:  store,
		Runner: runEngine,
		Buffer: buffer,
		WS:     logs.NewWebSocketHandler(hub),
	}

	addr := ":" + envString("PORT", "8080")
	server := &http.Server{
		Addr:              addr,
		Handler:           api.NewRouter(handler),
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("cicd-engine API listening on %s", addr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func buildStore(ctx context.Context) (db.Store, func()) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		log.Print("POSTGRES_DSN not set; using in-memory store")
		return db.NewMemoryStore(), func() {}
	}

	store, err := db.OpenPostgres(ctx, dsn)
	if err != nil {
		log.Fatalf("open postgres: %v", err)
	}
	if err := store.EnsureSchema(ctx); err != nil {
		log.Fatalf("apply migrations: %v", err)
	}
	return store, func() { _ = store.Close() }
}

func buildBuffer() logs.Buffer {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		log.Print("REDIS_ADDR not set; using in-memory log buffer")
		return logs.NewMemoryBuffer()
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	return logs.NewRedisBuffer(client)
}

func buildExecutor() runner.StepExecutor {
	if os.Getenv("EXECUTOR") == "shell" {
		log.Print("using local shell executor")
		return runner.ShellExecutor{}
	}

	executor, err := dockerexecutor.NewExecutor()
	if err != nil {
		log.Fatalf("create docker executor: %v", err)
	}
	return executor
}

func envString(key, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}

func envInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}
