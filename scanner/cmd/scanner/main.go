// Command scanner runs the tip EVM block ingest pipeline for one network.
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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"crypto_index/scanner/internal/bus"
	"crypto_index/scanner/internal/canonical"
	"crypto_index/scanner/internal/chain"
	"crypto_index/scanner/internal/evm"
	"crypto_index/scanner/internal/head"
	"crypto_index/scanner/internal/ingest"
	"crypto_index/scanner/internal/metrics"
	"crypto_index/scanner/internal/persist"
	"crypto_index/scanner/internal/rpc"
	"crypto_index/scanner/internal/servicecfg"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(logger); err != nil {
		logger.Error("scanner stopped", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	svc, err := servicecfg.FromEnv()
	if err != nil {
		return err
	}
	cfg, err := chain.Load(svc.ChainConfigPath)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	chainID := ingest.CAIP2(cfg.ChainID)
	reg := prometheus.NewRegistry()
	obs := metrics.New(reg, chainID)
	serveMetrics(svc.MetricsAddr, reg, logger)

	pool, err := rpc.DialPool(cfg)
	if err != nil {
		return err
	}
	pool.SetObserver(obs)
	client := evm.NewClient(pool)
	source := ingest.NewEVMSource(client)

	kafka, err := bus.Dial(svc.KafkaBrokers)
	if err != nil {
		return err
	}
	defer kafka.Close()
	publisher := bus.NewPublisher(chainID, bus.NewFranzWriter(kafka))
	pipeline := ingest.NewPipeline(cfg, source, publisher)
	pipeline.SetMetrics(obs)

	store := persist.NewFileStore(svc.WindowPath)
	if err := restoreWindow(svc, pipeline, store, logger); err != nil {
		return err
	}

	handler := &persistingHandler{pipeline: pipeline, store: store}
	poller := head.NewPoller(client, handler, head.Options{
		Interval:    cfg.BlockTime,
		StartHeight: svc.StartHeight,
	})
	if headRef, ok := pipeline.Window().Head(); ok && svc.StartHeight == 0 {
		poller.ResumeFrom(headRef.Number)
	}
	poller.SetLagHook(func(latest, processed uint64) {
		if latest >= processed {
			obs.SetHeadLag(float64(latest - processed))
			return
		}
		obs.SetHeadLag(0)
	})

	tracker := head.NewTracker(poller, dialHeads(ctx, cfg, logger))
	logger.Info("scanner starting",
		"chain", chainID,
		"name", cfg.Name,
		"start_height", svc.StartHeight,
		"window_path", svc.WindowPath,
		"metrics", svc.MetricsAddr,
		"brokers", svc.KafkaBrokers,
	)
	return tracker.Run(ctx)
}

func restoreWindow(svc servicecfg.Config, pipeline *ingest.Pipeline, store *persist.FileStore, logger *slog.Logger) error {
	if svc.StartHeight > 0 {
		return nil
	}
	state, err := store.Load()
	if err != nil {
		return err
	}
	if len(state.Blocks) == 0 {
		return nil
	}
	if err := pipeline.Restore(state); err != nil {
		return err
	}
	headRef, _ := pipeline.Window().Head()
	logger.Info("restored canonical window", "head", headRef.Number, "blocks", len(state.Blocks))
	return nil
}

func dialHeads(ctx context.Context, cfg chain.Config, logger *slog.Logger) head.Subscriber {
	urls := make([]string, 0, len(cfg.Endpoints))
	for _, endpoint := range cfg.Endpoints {
		urls = append(urls, endpoint.WS)
	}
	wsURL := evm.FirstWSURL(urls)
	if wsURL == "" {
		logger.Info("no websocket url; polling only")
		return nil
	}
	sub, err := evm.DialHeads(ctx, wsURL)
	if err != nil {
		logger.Error("websocket dial failed; polling fallback", "err", err)
		return nil
	}
	return sub
}

func serveMetrics(addr string, reg *prometheus.Registry, logger *slog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("metrics listening", "addr", addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server", "err", err)
		}
	}()
}

type persistingHandler struct {
	pipeline *ingest.Pipeline
	store    *persist.FileStore
}

func (h *persistingHandler) HandleHead(ctx context.Context, ref canonical.BlockRef) error {
	if err := h.pipeline.HandleHead(ctx, ref); err != nil {
		return err
	}
	if err := h.store.Save(h.pipeline.Snapshot()); err != nil {
		return fmt.Errorf("scanner: persist window: %w", err)
	}
	return nil
}
