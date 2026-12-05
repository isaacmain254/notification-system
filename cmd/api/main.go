package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/isaacmain254/notification-system/internal/config"
	"github.com/isaacmain254/notification-system/internal/database"
	"github.com/isaacmain254/notification-system/internal/events"
	apphttp "github.com/isaacmain254/notification-system/internal/http"
	"github.com/isaacmain254/notification-system/internal/lifecycle"
	"github.com/isaacmain254/notification-system/internal/observability"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cfg, err := config.LoadConfig()

	if err != nil {
		logger.Error("load configuration", "error", err)
		os.Exit(1)
	}
	startupCtx, startupCancel := context.WithTimeout(context.Background(), 5*time.Second)
	pool, err := database.OpenPool(startupCtx, &cfg.Database)
	startupCancel()
	if err != nil {
		logger.Error("connect to database", "error", err)
		os.Exit(1)
	}
	defer pool.Close()
	repository := database.NewRepository(pool)
	metrics := observability.NewMetrics()

	server := &http.Server{
		Addr:              ":" + cfg.Service.Port,
		Handler:           apphttp.NewRouterWithMetrics(repository, events.NewService(repository), logger, metrics, repository),
		ReadHeaderTimeout: 5 * time.Second,
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		logger.Error("listen for HTTP requests", "addr", server.Addr, "error", err)
		os.Exit(1)
	}

	// Setup signal context
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	serverResult := make(chan error, 1)
	go func() {
		logger.Info("HTTP server starting", "addr", server.Addr, "service", cfg.Service.Name, "environment", cfg.Service.Environment)
		serverResult <- lifecycle.ServeHTTP(ctx, server, listener, 30*time.Second)
	}()
	metricsResult := make(chan error, 1)
	go func() {
		metricsResult <- observability.RunMetricsServer(ctx, cfg.Metrics.APIAddress, metrics, logger)
	}()

	var runErr error
	serverStopped := false
	metricsStopped := false
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-serverResult:
		serverStopped = true
		if err != nil {
			runErr = err
			logger.Error("HTTP server failed", "error", err)
			stop()
		} else if ctx.Err() == nil {
			runErr = errors.New("HTTP server stopped unexpectedly")
			stop()
		}
	case err := <-metricsResult:
		metricsStopped = true
		if err != nil {
			runErr = err
			logger.Error("metrics server failed", "error", err)
			stop()
		} else if ctx.Err() == nil {
			runErr = errors.New("metrics server stopped unexpectedly")
			logger.Error("metrics server stopped unexpectedly")
			stop()
		}
	}
	stop()
	if !serverStopped {
		select {
		case err := <-serverResult:
			if err != nil {
				logger.Error("HTTP server shutdown failed", "error", err)
				if runErr == nil {
					runErr = err
				}
			}
		case <-time.After(31 * time.Second):
			logger.Error("HTTP server did not stop before timeout")
			if runErr == nil {
				runErr = errors.New("HTTP server shutdown timed out")
			}
		}
	}
	if !metricsStopped {
		select {
		case err := <-metricsResult:
			if err != nil {
				logger.Error("metrics server shutdown failed", "error", err)
				if runErr == nil {
					runErr = err
				}
			}
		case <-time.After(6 * time.Second):
			logger.Error("metrics server did not stop before timeout")
			if runErr == nil {
				runErr = errors.New("metrics server shutdown timed out")
			}
		}
	}
	logger.Info("HTTP server stopped")
	if runErr != nil {
		os.Exit(1)
	}
}
