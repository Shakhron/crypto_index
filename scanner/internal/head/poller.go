// Package head polls the chain tip and feeds sequential block refs downstream.
package head

import (
	"context"
	"fmt"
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

// PollOnce fetches the tip and gap-fills every missing height through it.
func (p *Poller) PollOnce(ctx context.Context) error {
	latest, err := p.tip.BlockNumber(ctx)
	if err != nil {
		return fmt.Errorf("head: tip: %w", err)
	}
	from, err := p.nextHeight(latest)
	if err != nil {
		return err
	}
	for number := from; number <= latest; number++ {
		ref, err := p.tip.HeaderByNumber(ctx, number)
		if err != nil {
			return fmt.Errorf("head: header %d: %w", number, err)
		}
		if err := p.handler.HandleHead(ctx, ref); err != nil {
			return fmt.Errorf("head: handle %d: %w", number, err)
		}
		p.last = number
		p.started = true
	}
	return nil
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
	ticker := time.NewTicker(p.opts.Interval)
	defer ticker.Stop()
	if err := p.PollOnce(ctx); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := p.PollOnce(ctx); err != nil {
				return err
			}
		}
	}
}
