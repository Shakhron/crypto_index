package mempool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/scanner/internal/evm"
)

// Lookup loads a pending transaction by hash.
type Lookup interface {
	TransactionByHash(ctx context.Context, hash common.Hash) (*evm.PendingTx, error)
}

// HashSubscriber streams pending transaction hashes.
type HashSubscriber interface {
	SubscribePendingHashes(ctx context.Context) (<-chan common.Hash, <-chan error, error)
}

// FilterSource polls pending hashes over HTTP filters.
type FilterSource interface {
	NewPendingFilter(ctx context.Context) (string, error)
	PendingFilterChanges(ctx context.Context, filterID string) ([]common.Hash, error)
}

// EventPublisher publishes mempool events.
type EventPublisher interface {
	Publish(ctx context.Context, value any) error
}

// Watcher looks up pending hashes and publishes mempool events.
type Watcher struct {
	pool      *Pool
	lookup    Lookup
	publisher EventPublisher
	opts      Options
	sub       HashSubscriber
	filter    FilterSource
	now       func() time.Time
	metrics   Observer
	logger    *slog.Logger
}

// Observer records mempool watcher signals.
type Observer interface {
	SetMempoolPending(n float64)
}

// NewWatcher wires lookup, pool, and publisher.
func NewWatcher(pool *Pool, lookup Lookup, publisher EventPublisher, opts Options) *Watcher {
	if pool == nil {
		panic("mempool: nil pool")
	}
	if lookup == nil {
		panic("mempool: nil lookup")
	}
	if publisher == nil {
		panic("mempool: nil publisher")
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = time.Second
	}
	return &Watcher{
		pool:      pool,
		lookup:    lookup,
		publisher: publisher,
		opts:      opts,
		now:       func() time.Time { return time.Now().UTC() },
		logger:    slog.Default(),
	}
}

// SetLogger attaches structured logging for mempool ingest.
func (w *Watcher) SetLogger(logger *slog.Logger) {
	if logger == nil {
		w.logger = slog.Default()
		return
	}
	w.logger = logger
}

// SetSubscriber attaches an optional websocket hash stream.
func (w *Watcher) SetSubscriber(sub HashSubscriber) {
	w.sub = sub
}

// SetFilter attaches an HTTP pending-filter fallback.
func (w *Watcher) SetFilter(filter FilterSource) {
	w.filter = filter
}

// SetMetrics attaches an optional pending-set gauge.
func (w *Watcher) SetMetrics(metrics Observer) {
	w.metrics = metrics
}

// Run follows pending hashes until ctx is cancelled.
//
// Transient subscribe or lookup failures restart the watcher so canonical
// block ingest can keep running in the same process.
func (w *Watcher) Run(ctx context.Context) error {
	for {
		err := w.runOnce(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			w.logError("mempool watcher retry", err)
			timer := time.NewTimer(w.opts.PollInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
}

func (w *Watcher) runOnce(ctx context.Context) error {
	if w.sub != nil {
		hashes, errc, err := w.sub.SubscribePendingHashes(ctx)
		if err == nil {
			w.logInfo("mempool watching pending hashes", "source", "websocket")
			return w.follow(ctx, hashes, errc)
		}
		w.logError("pending subscribe failed; polling fallback", err)
	}
	return w.poll(ctx)
}

// HandleHash looks up hash and publishes observation events.
func (w *Watcher) HandleHash(ctx context.Context, hash common.Hash) error {
	tx, err := w.lookup.TransactionByHash(ctx, hash)
	if err != nil {
		if errors.Is(err, evm.ErrNotFound) {
			return w.publishAll(ctx, w.pool.Drop(hash, w.now()))
		}
		return fmt.Errorf("mempool: lookup %s: %w", hash, err)
	}
	if tx.BlockHash != nil {
		return w.Include(ctx, []common.Hash{hash})
	}
	return w.publishAll(ctx, w.pool.Observe(tx, w.now()))
}

// Include marks hashes as mined in a canonical block.
func (w *Watcher) Include(ctx context.Context, hashes []common.Hash) error {
	return w.publishAll(ctx, w.pool.Include(hashes, w.now()))
}

// Sweep re-looks up tracked hashes, drops missing ones, and expires stale txs.
func (w *Watcher) Sweep(ctx context.Context) error {
	now := w.now()
	if err := w.publishAll(ctx, w.pool.Expire(now)); err != nil {
		return err
	}
	for _, hash := range w.pool.Hashes() {
		tx, err := w.lookup.TransactionByHash(ctx, hash)
		if err != nil {
			if errors.Is(err, evm.ErrNotFound) {
				if pubErr := w.publishAll(ctx, w.pool.Drop(hash, now)); pubErr != nil {
					return pubErr
				}
			}
			continue
		}
		if tx.BlockHash != nil {
			if err := w.Include(ctx, []common.Hash{hash}); err != nil {
				return err
			}
			continue
		}
		if err := w.publishAll(ctx, w.pool.Observe(tx, now)); err != nil {
			return err
		}
	}
	w.reportPending()
	return nil
}

func (w *Watcher) follow(ctx context.Context, hashes <-chan common.Hash, errc <-chan error) error {
	ticker := time.NewTicker(w.opts.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err, ok := <-errc:
			if !ok || err != nil {
				if err != nil {
					w.logError("pending websocket ended; polling fallback", err)
				} else {
					w.logInfo("pending websocket closed; polling fallback")
				}
				return w.poll(ctx)
			}
		case hash, ok := <-hashes:
			if !ok {
				w.logInfo("pending hash stream closed; polling fallback")
				return w.poll(ctx)
			}
			w.ignoreUnlessCanceled(ctx, "mempool lookup", w.HandleHash(ctx, hash), "tx", hash.Hex())
		case <-ticker.C:
			w.ignoreUnlessCanceled(ctx, "mempool sweep", w.Sweep(ctx))
		}
	}
}

func (w *Watcher) poll(ctx context.Context) error {
	if w.filter == nil {
		w.logInfo("mempool watching pending hashes", "source", "sweep")
		return w.sweepLoop(ctx)
	}
	filterID, err := w.filter.NewPendingFilter(ctx)
	if err != nil {
		return fmt.Errorf("mempool: pending filter: %w", err)
	}
	w.logInfo("mempool watching pending hashes", "source", "filter")
	ticker := time.NewTicker(w.opts.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			hashes, err := w.filter.PendingFilterChanges(ctx, filterID)
			if err != nil {
				return fmt.Errorf("mempool: filter changes: %w", err)
			}
			for _, hash := range hashes {
				w.ignoreUnlessCanceled(ctx, "mempool lookup", w.HandleHash(ctx, hash), "tx", hash.Hex())
			}
			w.ignoreUnlessCanceled(ctx, "mempool sweep", w.Sweep(ctx))
		}
	}
}

func (w *Watcher) sweepLoop(ctx context.Context) error {
	ticker := time.NewTicker(w.opts.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			w.ignoreUnlessCanceled(ctx, "mempool sweep", w.Sweep(ctx))
		}
	}
}

func (w *Watcher) ignoreUnlessCanceled(ctx context.Context, msg string, err error, attrs ...any) {
	if err == nil || ctx.Err() != nil {
		return
	}
	w.logError(msg, err, attrs...)
}

func (w *Watcher) logInfo(msg string, attrs ...any) {
	if w.logger == nil {
		return
	}
	w.logger.Info(msg, attrs...)
}

func (w *Watcher) logError(msg string, err error, attrs ...any) {
	if w.logger == nil {
		return
	}
	args := append([]any{"err", err}, attrs...)
	w.logger.Error(msg, args...)
}

func (w *Watcher) publishAll(ctx context.Context, events []any) error {
	for _, value := range events {
		if err := w.publisher.Publish(ctx, value); err != nil {
			return fmt.Errorf("mempool: publish: %w", err)
		}
	}
	w.reportPending()
	return nil
}

func (w *Watcher) reportPending() {
	if w.metrics == nil {
		return
	}
	w.metrics.SetMempoolPending(float64(w.pool.Len()))
}
