// Package ingest turns observed heads into ordered bus block events.
package ingest

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/canonical"
	"crypto_index/scanner/internal/chain"
	"crypto_index/scanner/internal/evm"
	"crypto_index/scanner/internal/normalize"
	"crypto_index/scanner/internal/persist"
)

// BlockSource loads headers and tip block payloads by hash.
type BlockSource interface {
	canonical.HeaderSource
	BlockByHash(ctx context.Context, hash common.Hash) (*evm.Block, error)
	BlockReceipts(ctx context.Context, hash common.Hash) ([]*types.Receipt, error)
	InternalTransfers(ctx context.Context, hash common.Hash) ([]evm.InternalTransfer, error)
	FinalizedHeader(ctx context.Context) (canonical.BlockRef, error)
}

// EventPublisher publishes encoded block events to the bus.
type EventPublisher interface {
	Publish(ctx context.Context, value any) error
}

// Pipeline reconciles heads with the canonical window and publishes events.
//
// Pipeline is not safe for concurrent use.
type Pipeline struct {
	chainID   string
	cfg       chain.Config
	window    *canonical.Window
	follower  *canonical.Follower
	source    BlockSource
	publisher EventPublisher
	confirmed map[common.Hash]struct{}
	finalized map[common.Hash]struct{}
	now       func() time.Time
	metrics   ReorgObserver
}

// ReorgObserver records a detected reorganization.
type ReorgObserver interface {
	ObserveReorg(depth int)
}

// SetMetrics attaches an optional reorg observer.
func (p *Pipeline) SetMetrics(metrics ReorgObserver) {
	p.metrics = metrics
}

// NewPipeline wires a tip ingest pipeline for cfg.
func NewPipeline(cfg chain.Config, source BlockSource, publisher EventPublisher) *Pipeline {
	if source == nil {
		panic("ingest: nil source")
	}
	if publisher == nil {
		panic("ingest: nil publisher")
	}
	window := canonical.NewWindow(cfg.Window)
	return &Pipeline{
		chainID:   CAIP2(cfg.ChainID),
		cfg:       cfg,
		window:    window,
		follower:  canonical.NewFollower(window, source),
		source:    source,
		publisher: publisher,
		confirmed: make(map[common.Hash]struct{}),
		finalized: make(map[common.Hash]struct{}),
		now:       func() time.Time { return time.Now().UTC() },
	}
}

// Window returns the live canonical window.
func (p *Pipeline) Window() *canonical.Window {
	return p.window
}

// Snapshot returns the durable window and confirmation state.
func (p *Pipeline) Snapshot() persist.State {
	confirmed := make([]common.Hash, 0, len(p.confirmed))
	for hash := range p.confirmed {
		confirmed = append(confirmed, hash)
	}
	finalized := make([]common.Hash, 0, len(p.finalized))
	for hash := range p.finalized {
		finalized = append(finalized, hash)
	}
	return persist.State{
		Blocks:    p.window.Snapshot(),
		Confirmed: confirmed,
		Finalized: finalized,
	}
}

// Restore rebuilds the window and confirmation sets from a saved snapshot.
func (p *Pipeline) Restore(state persist.State) error {
	window, err := canonical.RestoreWindow(p.cfg.Window, state.Blocks)
	if err != nil {
		return fmt.Errorf("ingest: restore window: %w", err)
	}
	p.window = window
	p.follower = canonical.NewFollower(window, p.source)
	p.confirmed = make(map[common.Hash]struct{}, len(state.Confirmed))
	for _, hash := range state.Confirmed {
		p.confirmed[hash] = struct{}{}
	}
	p.finalized = make(map[common.Hash]struct{}, len(state.Finalized))
	for _, hash := range state.Finalized {
		p.finalized[hash] = struct{}{}
	}
	return nil
}

// HandleHead reconciles ref with the window and publishes bus events.
//
// Order for one update: block_reverted* → block_added* → block_confirmed* /
// block_finalized*.
func (p *Pipeline) HandleHead(ctx context.Context, ref canonical.BlockRef) error {
	update, err := p.follower.Apply(ctx, ref)
	if err != nil {
		return err
	}
	if update.IsEmpty() {
		return p.publishProgress(ctx)
	}
	if p.metrics != nil && len(update.Reverted) > 0 {
		p.metrics.ObserveReorg(len(update.Reverted))
	}
	for _, reverted := range update.Reverted {
		delete(p.confirmed, reverted.Hash)
		delete(p.finalized, reverted.Hash)
		if err := p.publish(ctx, event.BlockReverted{
			Envelope: p.envelope(event.TypeBlockReverted),
			Height:   reverted.Number,
			ID:       reverted.Hash.Hex(),
		}); err != nil {
			return err
		}
	}
	for _, added := range update.Added {
		msg, err := p.buildAdded(ctx, added)
		if err != nil {
			return err
		}
		if err := p.publish(ctx, msg); err != nil {
			return err
		}
	}
	return p.publishProgress(ctx)
}

func (p *Pipeline) buildAdded(ctx context.Context, ref canonical.BlockRef) (event.BlockAdded, error) {
	block, err := p.source.BlockByHash(ctx, ref.Hash)
	if err != nil {
		return event.BlockAdded{}, fmt.Errorf("ingest: block %s: %w", ref.Hash, err)
	}
	receipts, err := p.source.BlockReceipts(ctx, ref.Hash)
	if err != nil {
		return event.BlockAdded{}, fmt.Errorf("ingest: receipts %s: %w", ref.Hash, err)
	}
	internals, err := p.source.InternalTransfers(ctx, ref.Hash)
	if err != nil {
		return event.BlockAdded{}, fmt.Errorf("ingest: traces %s: %w", ref.Hash, err)
	}
	msg := normalize.Block(p.chainID, block, receipts, internals)
	msg.ProducedAt = p.now()
	return msg, nil
}

func (p *Pipeline) publishProgress(ctx context.Context) error {
	tip, ok := p.window.Head()
	if !ok {
		return nil
	}
	if err := p.publishConfirmations(ctx, tip.Number); err != nil {
		return err
	}
	return p.publishFinality(ctx, tip.Number)
}

func (p *Pipeline) publishConfirmations(ctx context.Context, tip uint64) error {
	if tip < p.cfg.Confirmations {
		return nil
	}
	threshold := tip - p.cfg.Confirmations
	return p.forEachWindowBlock(func(ref canonical.BlockRef) error {
		if ref.Number > threshold {
			return nil
		}
		if _, done := p.confirmed[ref.Hash]; done {
			return nil
		}
		if err := p.publish(ctx, event.BlockConfirmed{
			Envelope: p.envelope(event.TypeBlockConfirmed),
			Height:   ref.Number,
			ID:       ref.Hash.Hex(),
		}); err != nil {
			return err
		}
		p.confirmed[ref.Hash] = struct{}{}
		return nil
	})
}

func (p *Pipeline) publishFinality(ctx context.Context, tip uint64) error {
	switch p.cfg.Finality.Strategy {
	case chain.FinalityDepth:
		if tip < p.cfg.Finality.Depth {
			return nil
		}
		threshold := tip - p.cfg.Finality.Depth
		return p.finalizeThrough(ctx, threshold)
	case chain.FinalityTag:
		finalized, err := p.source.FinalizedHeader(ctx)
		if err != nil {
			return fmt.Errorf("ingest: finalized tag: %w", err)
		}
		return p.finalizeThrough(ctx, finalized.Number)
	default:
		return fmt.Errorf("ingest: unknown finality strategy %q", p.cfg.Finality.Strategy)
	}
}

func (p *Pipeline) finalizeThrough(ctx context.Context, threshold uint64) error {
	return p.forEachWindowBlock(func(ref canonical.BlockRef) error {
		if ref.Number > threshold {
			return nil
		}
		if _, done := p.finalized[ref.Hash]; done {
			return nil
		}
		if err := p.publish(ctx, event.BlockFinalized{
			Envelope: p.envelope(event.TypeBlockFinalized),
			Height:   ref.Number,
			ID:       ref.Hash.Hex(),
		}); err != nil {
			return err
		}
		p.finalized[ref.Hash] = struct{}{}
		return nil
	})
}

func (p *Pipeline) forEachWindowBlock(fn func(canonical.BlockRef) error) error {
	tail, ok := p.window.Tail()
	if !ok {
		return nil
	}
	head, _ := p.window.Head()
	for number := tail.Number; number <= head.Number; number++ {
		ref, ok := p.window.Get(number)
		if !ok {
			continue
		}
		if err := fn(ref); err != nil {
			return err
		}
	}
	return nil
}

func (p *Pipeline) publish(ctx context.Context, value any) error {
	if err := p.publisher.Publish(ctx, value); err != nil {
		return fmt.Errorf("ingest: publish: %w", err)
	}
	return nil
}

func (p *Pipeline) envelope(typ event.Type) event.Envelope {
	return event.Envelope{
		V:          event.SchemaVersion,
		Type:       typ,
		Chain:      p.chainID,
		Family:     event.FamilyEVM,
		ProducedAt: p.now(),
	}
}

// CAIP2 returns the CAIP-2 network id for an EVM chain id.
func CAIP2(chainID uint64) string {
	return "eip155:" + strconv.FormatUint(chainID, 10)
}
