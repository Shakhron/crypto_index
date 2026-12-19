// Command smoke runs tip ingest against a local chain with an in-memory bus.
//
// Usage:
//
//	CHAIN_CONFIG=configs/chains/anvil.yaml START_HEIGHT=1 go run ./scanner/cmd/smoke
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/chain"
	"crypto_index/scanner/internal/evm"
	"crypto_index/scanner/internal/head"
	"crypto_index/scanner/internal/ingest"
	"crypto_index/scanner/internal/rpc"
	"crypto_index/scanner/internal/servicecfg"
)

type recordingPublisher struct {
	events []any
}

func (p *recordingPublisher) Publish(_ context.Context, value any) error {
	p.events = append(p.events, value)
	return nil
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(logger); err != nil {
		logger.Error("smoke failed", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	svc, err := servicecfg.FromEnv()
	if err != nil {
		// Defaults for local anvil smoke.
		svc = servicecfg.Config{
			ChainConfigPath: "configs/chains/anvil.yaml",
			KafkaBrokers:    []string{"unused"},
			StartHeight:     1,
		}
		if path := os.Getenv("CHAIN_CONFIG"); path != "" {
			svc.ChainConfigPath = path
		}
		if raw := os.Getenv("START_HEIGHT"); raw != "" {
			n, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				return err
			}
			svc.StartHeight = n
		}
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
	pub := &recordingPublisher{}
	pipeline := ingest.NewPipeline(cfg, source, pub)
	poller := head.NewPoller(client, pipeline, head.Options{
		Interval:    cfg.BlockTime,
		StartHeight: svc.StartHeight,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if err := poller.PollOnce(ctx); err != nil {
			return err
		}
		if hasNativeAdded(pub.events) {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(cfg.BlockTime):
		}
	}

	raw, err := json.MarshalIndent(summarize(pub.events), "", "  ")
	if err != nil {
		return err
	}
	logger.Info("smoke events", "summary", string(raw))

	if !hasNativeAdded(pub.events) {
		return fmt.Errorf("smoke: no block_added with native transfer (events=%d)", len(pub.events))
	}
	logger.Info("smoke ok", "events", len(pub.events), "chain", ingest.CAIP2(cfg.ChainID))
	return nil
}

func hasNativeAdded(events []any) bool {
	for _, ev := range events {
		added, ok := ev.(event.BlockAdded)
		if !ok {
			continue
		}
		for _, xfer := range added.Transfers {
			if xfer.Kind == event.TransferKindNative && xfer.Amount != "" && xfer.Amount != "0" {
				return true
			}
		}
	}
	return false
}

func summarize(events []any) []map[string]any {
	out := make([]map[string]any, 0, len(events))
	for _, ev := range events {
		switch v := ev.(type) {
		case event.BlockAdded:
			out = append(out, map[string]any{
				"type": v.Type, "height": v.Height, "id": v.ID,
				"transfers": len(v.Transfers), "touched": len(v.Touched),
			})
		case event.BlockReverted:
			out = append(out, map[string]any{"type": v.Type, "height": v.Height, "id": v.ID})
		case event.BlockConfirmed:
			out = append(out, map[string]any{"type": v.Type, "height": v.Height, "id": v.ID})
		case event.BlockFinalized:
			out = append(out, map[string]any{"type": v.Type, "height": v.Height, "id": v.ID})
		}
	}
	return out
}
