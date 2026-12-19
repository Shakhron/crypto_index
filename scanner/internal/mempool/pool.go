// Package mempool tracks pending EVM transactions and emits bus events.
package mempool

import (
	"bytes"
	"math/big"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/evm"
	"crypto_index/scanner/internal/normalize"
)

const (
	defaultTTL        = 5 * time.Minute
	defaultMaxPending = 10_000
)

// Options configures the in-memory pending set and watcher polling.
type Options struct {
	TTL          time.Duration
	MaxPending   int
	PollInterval time.Duration
}

// Pool is the scanner's view of observed mempool transactions.
//
// Pool is safe for concurrent use.
type Pool struct {
	chain      string
	ttl        time.Duration
	maxPending int
	mu         sync.Mutex
	byHash     map[common.Hash]*tracked
	byNonce    map[nonceKey]common.Hash
}

type tracked struct {
	tx        *evm.PendingTx
	firstSeen time.Time
	added     event.MempoolTxAdded
}

type nonceKey struct {
	from  common.Address
	nonce uint64
}

// NewPool creates an empty pending set for chain.
func NewPool(chain string, opts Options) *Pool {
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = defaultTTL
	}
	maxPending := opts.MaxPending
	if maxPending <= 0 {
		maxPending = defaultMaxPending
	}
	return &Pool{
		chain:      chain,
		ttl:        ttl,
		maxPending: maxPending,
		byHash:     make(map[common.Hash]*tracked),
		byNonce:    make(map[nonceKey]common.Hash),
	}
}

// Observe records a looked-up pending transaction and returns events to publish.
func (p *Pool) Observe(tx *evm.PendingTx, now time.Time) []any {
	if tx == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now = now.UTC()
	if existing, ok := p.byHash[tx.Hash]; ok {
		if samePending(existing.tx, tx) {
			return nil
		}
		existing.tx = clonePending(tx)
		updated := updatedFrom(existing.added, tx, now)
		existing.added = addedFromUpdated(updated)
		return []any{updated}
	}
	out := p.evictIfFullLocked(now)
	out = append(out, p.replaceNonceLocked(tx, now)...)
	added := normalize.MempoolAdded(p.chain, tx, now)
	added.ProducedAt = now
	p.storeLocked(tx, now, added)
	return append(out, added)
}

// Include marks known hashes as mined and returns removal events.
func (p *Pool) Include(hashes []common.Hash, now time.Time) []any {
	p.mu.Lock()
	defer p.mu.Unlock()
	now = now.UTC()
	out := make([]any, 0)
	for _, hash := range hashes {
		if removed, ok := p.removeLocked(hash, event.MempoolReasonIncluded, nil, now); ok {
			out = append(out, removed)
		}
	}
	return out
}

// Drop marks a missing pending hash as dropped.
func (p *Pool) Drop(hash common.Hash, now time.Time) []any {
	p.mu.Lock()
	defer p.mu.Unlock()
	removed, ok := p.removeLocked(hash, event.MempoolReasonDropped, nil, now.UTC())
	if !ok {
		return nil
	}
	return []any{removed}
}

// Expire removes tracked transactions older than TTL.
func (p *Pool) Expire(now time.Time) []any {
	p.mu.Lock()
	defer p.mu.Unlock()
	now = now.UTC()
	out := make([]any, 0)
	for hash, item := range p.byHash {
		if now.Sub(item.firstSeen) < p.ttl {
			continue
		}
		if removed, ok := p.removeLocked(hash, event.MempoolReasonExpired, nil, now); ok {
			out = append(out, removed)
		}
	}
	return out
}

// Hashes returns the currently tracked pending hashes.
func (p *Pool) Hashes() []common.Hash {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]common.Hash, 0, len(p.byHash))
	for hash := range p.byHash {
		out = append(out, hash)
	}
	return out
}

// Len returns the number of tracked pending transactions.
func (p *Pool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.byHash)
}

func (p *Pool) evictIfFullLocked(now time.Time) []any {
	if len(p.byHash) < p.maxPending {
		return nil
	}
	var oldestHash common.Hash
	var oldest time.Time
	first := true
	for hash, item := range p.byHash {
		if first || item.firstSeen.Before(oldest) {
			oldestHash = hash
			oldest = item.firstSeen
			first = false
		}
	}
	removed, ok := p.removeLocked(oldestHash, event.MempoolReasonExpired, nil, now)
	if !ok {
		return nil
	}
	return []any{removed}
}

func (p *Pool) replaceNonceLocked(tx *evm.PendingTx, now time.Time) []any {
	key := nonceKey{from: tx.From, nonce: tx.Nonce}
	prev, ok := p.byNonce[key]
	if !ok || prev == tx.Hash {
		return nil
	}
	replacement := tx.Hash.Hex()
	removed, ok := p.removeLocked(prev, event.MempoolReasonReplaced, &replacement, now)
	if !ok {
		return nil
	}
	return []any{removed}
}

func (p *Pool) storeLocked(tx *evm.PendingTx, now time.Time, added event.MempoolTxAdded) {
	cloned := clonePending(tx)
	p.byHash[tx.Hash] = &tracked{tx: cloned, firstSeen: now, added: added}
	p.byNonce[nonceKey{from: tx.From, nonce: tx.Nonce}] = tx.Hash
}

func (p *Pool) removeLocked(
	hash common.Hash,
	reason event.MempoolReason,
	replacement *string,
	now time.Time,
) (event.MempoolTxRemoved, bool) {
	item, ok := p.byHash[hash]
	if !ok {
		return event.MempoolTxRemoved{}, false
	}
	delete(p.byHash, hash)
	key := nonceKey{from: item.tx.From, nonce: item.tx.Nonce}
	if current, exists := p.byNonce[key]; exists && current == hash {
		delete(p.byNonce, key)
	}
	return event.MempoolTxRemoved{
		Envelope: event.Envelope{
			V:          event.SchemaVersion,
			Type:       event.TypeMempoolTxRemoved,
			Chain:      p.chain,
			Family:     event.FamilyEVM,
			ProducedAt: now,
		},
		TxID:            item.added.TxID,
		From:            item.added.From,
		To:              item.added.To,
		Touched:         item.added.Touched,
		Transfers:       item.added.Transfers,
		FirstSeenAt:     item.firstSeen,
		Reason:          reason,
		ReplacementTxID: replacement,
		FamilyData:      item.added.FamilyData,
	}, true
}

func updatedFrom(added event.MempoolTxAdded, tx *evm.PendingTx, now time.Time) event.MempoolTxUpdated {
	fresh := normalize.MempoolAdded(added.Chain, tx, added.FirstSeenAt)
	return event.MempoolTxUpdated{
		Envelope: event.Envelope{
			V:          event.SchemaVersion,
			Type:       event.TypeMempoolTxUpdated,
			Chain:      added.Chain,
			Family:     event.FamilyEVM,
			ProducedAt: now,
		},
		TxID:        fresh.TxID,
		From:        fresh.From,
		To:          fresh.To,
		Touched:     fresh.Touched,
		Transfers:   fresh.Transfers,
		FirstSeenAt: added.FirstSeenAt,
		FamilyData:  fresh.FamilyData,
	}
}

func addedFromUpdated(updated event.MempoolTxUpdated) event.MempoolTxAdded {
	return event.MempoolTxAdded{
		Envelope: event.Envelope{
			V:          event.SchemaVersion,
			Type:       event.TypeMempoolTxAdded,
			Chain:      updated.Chain,
			Family:     updated.Family,
			ProducedAt: updated.ProducedAt,
		},
		TxID:        updated.TxID,
		From:        updated.From,
		To:          updated.To,
		Touched:     updated.Touched,
		Transfers:   updated.Transfers,
		FirstSeenAt: updated.FirstSeenAt,
		FamilyData:  updated.FamilyData,
	}
}

func samePending(a, b *evm.PendingTx) bool {
	if a.Nonce != b.Nonce || a.Gas != b.Gas || a.Type != b.Type {
		return false
	}
	if !equalAddr(a.To, b.To) || !equalBig(a.Value, b.Value) {
		return false
	}
	if !equalBig(a.GasPrice, b.GasPrice) || !equalBig(a.MaxFeePerGas, b.MaxFeePerGas) {
		return false
	}
	if !equalBig(a.MaxPriorityFeePerGas, b.MaxPriorityFeePerGas) {
		return false
	}
	return bytes.Equal(a.Input, b.Input)
}

func equalAddr(a, b *common.Address) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalBig(a, b *big.Int) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Cmp(b) == 0
}

func clonePending(tx *evm.PendingTx) *evm.PendingTx {
	cloned := *tx
	if tx.To != nil {
		to := *tx.To
		cloned.To = &to
	}
	cloned.Value = cloneBig(tx.Value)
	cloned.GasPrice = cloneBig(tx.GasPrice)
	cloned.MaxFeePerGas = cloneBig(tx.MaxFeePerGas)
	cloned.MaxPriorityFeePerGas = cloneBig(tx.MaxPriorityFeePerGas)
	if tx.Input != nil {
		cloned.Input = append([]byte(nil), tx.Input...)
	}
	if tx.BlockHash != nil {
		hash := *tx.BlockHash
		cloned.BlockHash = &hash
	}
	return &cloned
}

func cloneBig(value *big.Int) *big.Int {
	if value == nil {
		return nil
	}
	return new(big.Int).Set(value)
}
