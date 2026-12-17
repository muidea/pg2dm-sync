// Command syncd is the single-binary daemon for PostgreSQL -> Dameng DM8 replication.
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/muidea/pg2dm-sync/internal/config"
	"github.com/muidea/pg2dm-sync/internal/control"
	"github.com/muidea/pg2dm-sync/internal/ddl"
)

func main() {
	cfgPath := flag.String("config", "configs/config.example.yaml", "path to pg2dm-sync YAML config")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load config: %v\n", err)
		os.Exit(1)
	}

	logger := newLogger(cfg.Server.LogLevel)
	logger.Info("starting pg2dm-sync", "summary", cfg.RedactedSummary())

	lockFile, err := acquireFlock(cfg.Storage.DataDir)
	if err != nil {
		logger.Error("failed to acquire single-instance flock", "dir", cfg.Storage.DataDir, "error", err)
		os.Exit(1)
	}
	defer func() {
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cp, err := control.NewControlPlane(ctx, cfg, logger)
	if err != nil {
		logger.Error("control plane initialization failed", "error", config.RedactText(err.Error(), cfg.SourcePG.Password, cfg.TargetDM.Password, cfg.Server.AdminToken))
		os.Exit(1)
	}

	if err := cp.Start(ctx); err != nil {
		logger.Error("control plane stopped with error", "error", config.RedactText(err.Error(), cfg.SourcePG.Password, cfg.TargetDM.Password, cfg.Server.AdminToken))
		os.Exit(1)
	}

	logger.Info("shutting down gracefully...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cp.Shutdown(shutCtx)
	logger.Info("pg2dm-sync exited cleanly")
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}

func acquireFlock(dataDir string) (*os.File, error) {
	if err := os.MkdirAll(dataDir, 0o750); err != nil {
		return nil, err
	}
	lockPath := filepath.Join(dataDir, "syncd.lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another pg2dm-sync instance holds %s: %w", lockPath, err)
	}
	return f, nil
}

// Keep unused reference sanity checks happy across packages.
var _ ddl.RowScanner = (*sql.Row)(nil)
