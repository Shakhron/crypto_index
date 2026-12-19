// Command scanner runs tip block ingest and mempool watch for one network.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/scanner/internal/bus"
	"crypto_index/scanner/internal/canonical"
	"crypto_index/scanner/internal/chain"
	"crypto_index/scanner/internal/evm"
	"crypto_index/scanner/internal/head"
	"crypto_index/scanner/internal/ingest"
	"crypto_index/scanner/internal/mempool"
	"crypto_index/scanner/internal/metrics"
	"crypto_index/scanner/internal/persist"
	"crypto_index/scanner/internal/rpc"
	"crypto_index/scanner/internal/servicecfg"
)

func main() {
	if err := run(); err != nil {
		slog.New(slog.NewJSONHandler(os.Stdout, nil)).Error("scanner stopped", "err", err)
		os.Exit(1)
	}
}

func run() error {
	svc, err := servicecfg.FromEnv()
	if err != nil {
		return err
	}
	cfg, err := chain.Load(svc.ChainConfigPath)
	if err != nil {
		return err
	}
	logger := newLogger(svc.LogLevel).With("service", "scanner")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	chainID := ingest.CAIP2(cfg.ChainID)
	logger = logger.With("chain", chainID, "network", cfg.Name)
	reg := prometheus.NewRegistry()
	obs := metrics.New(reg, chainID)
	serveMetrics(svc.MetricsAddr, reg, logger)

	pool, err := rpc.DialPool(cfg)
	if err != nil {
		logger.Error("rpc dial failed", "err", err)
		return err
	}
	pool.SetObserver(obs)
	pool.SetLogger(logger)
	client := evm.NewClient(pool)
	source := ingest.NewEVMSource(client)

	kafka, err := bus.Dial(svc.KafkaBrokers)
	if err != nil {
		logger.Error("kafka dial failed", "err", err)
		return err
	}
	logger.Info("kafka producer ready", "brokers", svc.KafkaBrokers)
	defer kafka.Close()
	publisher := bus.NewPublisher(chainID, bus.NewFranzWriter(kafka))
	pipeline := ingest.NewPipeline(cfg, source, publisher)
	pipeline.SetMetrics(obs)
	pipeline.SetLogger(logger)

	store := persist.NewFileStore(svc.WindowPath)
	if err := restoreWindow(svc, pipeline, store, logger); err != nil {
		logger.Error("restore window failed", "err", err, "path", svc.WindowPath)
		return err
	}

	pending := mempool.NewPool(chainID, mempool.Options{
		PollInterval: cfg.BlockTime,
	})
	watcher := mempool.NewWatcher(pending, client, publisher, mempool.Options{
		PollInterval: cfg.BlockTime,
	})
	watcher.SetFilter(client)
	watcher.SetMetrics(obs)
	watcher.SetLogger(logger)
	pipeline.SetInclusion(&mempoolInclusion{watcher: watcher, logger: logger})

	heads := dialHeads(ctx, cfg, logger)
	var headSub head.Subscriber
	if heads != nil {
		headSub = heads
		watcher.SetSubscriber(heads)
	}
	go runMempool(ctx, watcher, logger)

	handler := &persistingHandler{pipeline: pipeline, store: store, logger: logger}
	poller := head.NewPoller(client, handler, head.Options{
		Interval:    cfg.BlockTime,
		StartHeight: svc.StartHeight,
	})
	poller.SetLogger(logger)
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

	tracker := head.NewTracker(poller, headSub)
	tracker.SetLogger(logger)
	logger.Info("scanner starting",
		"start_height", svc.StartHeight,
		"window_path", svc.WindowPath,
		"metrics", svc.MetricsAddr,
		"brokers", svc.KafkaBrokers,
		"log_level", svc.LogLevel,
		"mempool", true,
	)
	err = tracker.Run(ctx)
	if err == nil || errors.Is(err, context.Canceled) {
		logger.Info("scanner stopped")
		return nil
	}
	logger.Error("scanner stopped", "err", err)
	return err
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

func dialHeads(ctx context.Context, cfg chain.Config, logger *slog.Logger) *evm.HeadSubscriber {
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
	logger.Info("websocket connected")
	return sub
}

func runMempool(ctx context.Context, watcher *mempool.Watcher, logger *slog.Logger) {
	if err := watcher.Run(ctx); err != nil && ctx.Err() == nil {
		logger.Error("mempool watcher stopped", "err", err)
	}
}

type mempoolInclusion struct {
	watcher *mempool.Watcher
	logger  *slog.Logger
}

func (s *mempoolInclusion) ObserveIncluded(ctx context.Context, hashes []common.Hash) {
	if err := s.watcher.Include(ctx, hashes); err != nil {
		s.logger.Error("mempool inclusion", "err", err)
	}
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
	logger   *slog.Logger
}

func (h *persistingHandler) HandleHead(ctx context.Context, ref canonical.BlockRef) error {
	if err := h.pipeline.HandleHead(ctx, ref); err != nil {
		return err
	}
	if err := h.store.Save(h.pipeline.Snapshot()); err != nil {
		if h.logger != nil {
			h.logger.Error("persist window failed", "err", err, "height", ref.Number, "hash", ref.Hash.Hex())
		}
		return fmt.Errorf("scanner: persist window: %w", err)
	}
	return nil
}

func newLogger(level string) *slog.Logger {
	var slogLevel slog.Level
	switch level {
	case "debug":
		slogLevel = slog.LevelDebug
	case "warn":
		slogLevel = slog.LevelWarn
	case "error":
		slogLevel = slog.LevelError
	default:
		slogLevel = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slogLevel}))
}
