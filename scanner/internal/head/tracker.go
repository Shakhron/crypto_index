package head

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"crypto_index/scanner/internal/canonical"
)

// Subscriber opens a stream of new canonical heads.
type Subscriber interface {
	SubscribeNewHeads(ctx context.Context) (<-chan canonical.BlockRef, <-chan error, error)
}

// Tracker follows the chain tip via newHeads and falls back to polling.
type Tracker struct {
	poller *Poller
	sub    Subscriber
	logger *slog.Logger
}

// SetLogger attaches structured head-tracking logs.
func (t *Tracker) SetLogger(logger *slog.Logger) {
	t.logger = logger
}

// NewTracker wires a poller with an optional websocket subscriber.
//
// A nil subscriber means polling only.
func NewTracker(poller *Poller, sub Subscriber) *Tracker {
	if poller == nil {
		panic("head: nil poller")
	}
	return &Tracker{poller: poller, sub: sub}
}

// Run follows heads until ctx is cancelled.
func (t *Tracker) Run(ctx context.Context) error {
	if err := t.poller.PollOnce(ctx); err != nil {
		return err
	}
	if t.sub == nil {
		t.logInfo("head tracking", "source", "poll")
		return t.poller.loop(ctx)
	}
	heads, errc, err := t.sub.SubscribeNewHeads(ctx)
	if err != nil {
		t.logError("newHeads subscribe failed; polling fallback", err)
		return t.poller.loop(ctx)
	}
	t.logInfo("head tracking", "source", "websocket")
	return t.follow(ctx, heads, errc)
}

func (t *Tracker) follow(ctx context.Context, heads <-chan canonical.BlockRef, errc <-chan error) error {
	if t.poller.opts.Interval <= 0 {
		return fmt.Errorf("head: interval must be positive")
	}
	ticker := time.NewTicker(t.poller.opts.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err, ok := <-errc:
			if !ok {
				t.logInfo("newHeads stream closed; polling fallback")
				return t.poller.loop(ctx)
			}
			if err != nil {
				t.logError("newHeads stream failed; polling fallback", err)
				return t.poller.loop(ctx)
			}
		case ref, ok := <-heads:
			if !ok {
				t.logInfo("newHeads channel closed; polling fallback")
				return t.poller.loop(ctx)
			}
			if err := t.poller.CatchUp(ctx, ref.Number); err != nil {
				t.logError("catch up failed", err, "height", ref.Number, "hash", ref.Hash.Hex())
				return err
			}
		case <-ticker.C:
			if err := t.poller.PollOnce(ctx); err != nil {
				t.logError("head poll failed", err)
				return err
			}
		}
	}
}

func (t *Tracker) logInfo(msg string, attrs ...any) {
	if t.logger == nil {
		return
	}
	t.logger.Info(msg, attrs...)
}

func (t *Tracker) logError(msg string, err error, attrs ...any) {
	if t.logger == nil {
		return
	}
	t.logger.Error(msg, append([]any{"err", err}, attrs...)...)
}
