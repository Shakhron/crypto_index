// Package head polls the chain tip and feeds sequential block refs downstream.
package head

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"crypto_index/scanner/internal/canonical"
)

// TipSource discovers the latest height and headers by number.
type TipSource interface {
	BlockNumber(ctx context.Context) (uint64, error)
	HeaderByNumber(ctx context.Context, number uint64) (canonical.BlockRef, error)
}

// Handler consumes each discovered head ref in order.
type Handler interface {
	HandleHead(ctx context.Context, ref canonical.BlockRef) error
}

// Options configures the poller.
type Options struct {
	// Interval between tip polls. Required for Run.
	Interval time.Duration
	// StartHeight is the first height to process. Zero means start at the
	// current tip (process only the latest block on the first poll).
	StartHeight uint64
}

// Poller walks block numbers sequentially and hands refs to a handler.
//
// After a number is known, downstream code must fetch bodies by hash.
type Poller struct {
	tip     TipSource
	handler Handler
	opts    Options
	last    uint64
	started bool
	onLag   func(latest, processed uint64)
	logger  *slog.Logger
}

// SetLogger attaches structured poller logs.
func (p *Poller) SetLogger(logger *slog.Logger) {
	p.logger = logger
}

// SetLagHook records head lag after each catch-up step.
func (p *Poller) SetLagHook(hook func(latest, processed uint64)) {
	p.onLag = hook
}

// NewPoller creates a poller. Interval may be zero when only PollOnce is used.
func NewPoller(tip TipSource, handler Handler, opts Options) *Poller {
	if tip == nil {
		panic("head: nil tip source")
	}
	if handler == nil {
		panic("head: nil handler")
	}
	return &Poller{tip: tip, handler: handler, opts: opts}
}

// LastHeight returns the last successfully handled height, or zero.
func (p *Poller) LastHeight() uint64 {
	return p.last
}

// ResumeFrom marks height as already processed so the next poll continues after it.
func (p *Poller) ResumeFrom(height uint64) {
	p.last = height
	p.started = true
}

// PollOnce fetches the tip and gap-fills every missing height through it.
func (p *Poller) PollOnce(ctx context.Context) error {
	latest, err := p.tip.BlockNumber(ctx)
	if err != nil {
		p.logError("tip fetch failed", err)
		return fmt.Errorf("head: tip: %w", err)
	}
	return p.CatchUp(ctx, latest)
}

// CatchUp gap-fills every missing height through latest.
func (p *Poller) CatchUp(ctx context.Context, latest uint64) error {
	from, err := p.nextHeight(latest)
	if err != nil {
		return err
	}
	if p.started && latest <= p.last {
		p.reportLag(latest)
		return nil
	}
	p.reportLag(latest)
	if latest > p.last && p.started && latest-p.last > 1 {
		p.logInfo("catching up heads", "from", from, "to", latest)
	}
	for number := from; number <= latest; number++ {
		ref, err := p.tip.HeaderByNumber(ctx, number)
		if err != nil {
			p.logError("header fetch failed", err, "height", number)
			return fmt.Errorf("head: header %d: %w", number, err)
		}
		if err := p.handler.HandleHead(ctx, ref); err != nil {
			p.logError("handle head failed", err, "height", number, "hash", ref.Hash.Hex())
			return fmt.Errorf("head: handle %d: %w", number, err)
		}
		p.last = number
		p.started = true
		p.reportLag(latest)
	}
	return nil
}

func (p *Poller) reportLag(latest uint64) {
	if p.onLag == nil {
		return
	}
	processed := p.last
	if latest < processed {
		p.onLag(latest, processed)
		return
	}
	p.onLag(latest, processed)
}

func (p *Poller) logInfo(msg string, attrs ...any) {
	if p.logger == nil {
		return
	}
	p.logger.Info(msg, attrs...)
}

func (p *Poller) logError(msg string, err error, attrs ...any) {
	if p.logger == nil {
		return
	}
	p.logger.Error(msg, append([]any{"err", err}, attrs...)...)
}

func (p *Poller) nextHeight(latest uint64) (uint64, error) {
	if p.started {
		return p.last + 1, nil
	}
	if p.opts.StartHeight > 0 {
		if p.opts.StartHeight > latest {
			return 0, fmt.Errorf("head: start height %d is above tip %d", p.opts.StartHeight, latest)
		}
		return p.opts.StartHeight, nil
	}
	return latest, nil
}

// Run polls until ctx is cancelled. The first error from PollOnce stops Run.
func (p *Poller) Run(ctx context.Context) error {
	if p.opts.Interval <= 0 {
		return fmt.Errorf("head: interval must be positive")
	}
	if err := p.PollOnce(ctx); err != nil {
		return err
	}
	return p.loop(ctx)
}

func (p *Poller) loop(ctx context.Context) error {
	if p.opts.Interval <= 0 {
		return fmt.Errorf("head: interval must be positive")
	}
	ticker := time.NewTicker(p.opts.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := p.PollOnce(ctx); err != nil {
				p.logError("head poll failed", err)
				return err
			}
		}
	}
}
