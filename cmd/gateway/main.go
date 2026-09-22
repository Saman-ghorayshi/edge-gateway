// Command gateway is the edge-gateway entrypoint: it loads configuration,
// wires every component and runs the HTTP/TLS listeners until SIGINT or
// SIGTERM.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Saman-ghorayshi/edge-gateway/internal/config"
	"github.com/Saman-ghorayshi/edge-gateway/internal/server"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "gateway: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger, err := buildLogger(cfg.LogLevel)
	if err != nil {
		return fmt.Errorf("build logger: %w", err)
	}
	logger.Info("edge-gateway starting",
		"listen", cfg.ListenAddr,
		"tls", cfg.TLSEnabled(),
		"postgres", cfg.PostgresDSN != "",
		"redis", cfg.RedisAddr,
	)

	srv, err := server.New(cfg, logger)
	if err != nil {
		return fmt.Errorf("assemble server: %w", err)
	}

	// Cancel the run context on SIGINT/SIGTERM; the server drains in-flight
	// requests for up to GW_SHUTDOWN_TIMEOUT and then exits cleanly.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return srv.Run(ctx)
}

// buildLogger selects the structured handler and level from config.
func buildLogger(level string) (*slog.Logger, error) {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "info":
		lvl = slog.LevelInfo
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		return nil, fmt.Errorf("unknown log level %q", level)
	}
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})
	return slog.New(handler), nil
}
