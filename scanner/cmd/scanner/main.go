// Command scanner runs the tip-only EVM block ingest pipeline for one network.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"crypto_index/scanner/internal/bus"
	"crypto_index/scanner/internal/chain"
	"crypto_index/scanner/internal/evm"
	"crypto_index/scanner/internal/head"
	"crypto_index/scanner/internal/ingest"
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

	pool, err := rpc.DialPool(cfg)
	if err != nil {
		return err
	}
	client := evm.NewClient(pool)
	source := ingest.NewEVMSource(client)

	kafka, err := bus.Dial(svc.KafkaBrokers)
	if err != nil {
		return err
	}
	defer kafka.Close()
	publisher := bus.NewPublisher(ingest.CAIP2(cfg.ChainID), bus.NewFranzWriter(kafka))
	pipeline := ingest.NewPipeline(cfg, source, publisher)

	poller := head.NewPoller(client, pipeline, head.Options{
		Interval:    cfg.BlockTime,
		StartHeight: svc.StartHeight,
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger.Info("scanner starting",
		"chain", ingest.CAIP2(cfg.ChainID),
		"name", cfg.Name,
		"start_height", svc.StartHeight,
		"brokers", svc.KafkaBrokers,
	)
	return poller.Run(ctx)
}
