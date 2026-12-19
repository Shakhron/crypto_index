package mempool

import (
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/evm"
)

func TestPool(t *testing.T) {
	from := common.HexToAddress("0x0000000000000000000000000000000000000001")
	to := common.HexToAddress("0x0000000000000000000000000000000000000002")
	hashA := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	hashB := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	seenAt := time.Date(2026, 3, 11, 12, 0, 0, 0, time.UTC)

	t.Run("should emit added on first observation and ignore duplicates", func(t *testing.T) {
		pool := NewPool("eip155:1", Options{TTL: time.Minute, MaxPending: 8})
		tx := pending(hashA, from, &to, 1, 1)

		got := pool.Observe(tx, seenAt)
		if len(got) != 1 {
			t.Fatalf("events %d", len(got))
		}
		added, ok := got[0].(event.MempoolTxAdded)
		if !ok || added.TxID != hashA.Hex() {
			t.Fatalf("added %+v", got[0])
		}
		if again := pool.Observe(tx, seenAt.Add(time.Second)); len(again) != 0 {
			t.Fatalf("duplicate %+v", again)
		}
	})

	t.Run("should emit updated when the same hash changes fees", func(t *testing.T) {
		pool := NewPool("eip155:1", Options{TTL: time.Minute, MaxPending: 8})
		tx := pending(hashA, from, &to, 1, 1)
		_ = pool.Observe(tx, seenAt)
		tx.GasPrice = big.NewInt(9)

		got := pool.Observe(tx, seenAt.Add(time.Second))
		if len(got) != 1 {
			t.Fatalf("events %d", len(got))
		}
		updated, ok := got[0].(event.MempoolTxUpdated)
		if !ok || updated.TxID != hashA.Hex() {
			t.Fatalf("updated %+v", got[0])
		}
		if !updated.FirstSeenAt.Equal(seenAt) {
			t.Fatalf("first_seen_at %s", updated.FirstSeenAt)
		}
	})

	t.Run("should replace the previous nonce occupant", func(t *testing.T) {
		pool := NewPool("eip155:1", Options{TTL: time.Minute, MaxPending: 8})
		_ = pool.Observe(pending(hashA, from, &to, 3, 1), seenAt)

		got := pool.Observe(pending(hashB, from, &to, 3, 2), seenAt.Add(time.Second))
		if len(got) != 2 {
			t.Fatalf("events %d %+v", len(got), got)
		}
		removed, ok := got[0].(event.MempoolTxRemoved)
		if !ok || removed.TxID != hashA.Hex() || removed.Reason != event.MempoolReasonReplaced {
			t.Fatalf("removed %+v", got[0])
		}
		if removed.ReplacementTxID == nil || *removed.ReplacementTxID != hashB.Hex() {
			t.Fatalf("replacement %+v", removed.ReplacementTxID)
		}
		added, ok := got[1].(event.MempoolTxAdded)
		if !ok || added.TxID != hashB.Hex() {
			t.Fatalf("added %+v", got[1])
		}
	})

	t.Run("should emit included removal for known hashes", func(t *testing.T) {
		pool := NewPool("eip155:1", Options{TTL: time.Minute, MaxPending: 8})
		_ = pool.Observe(pending(hashA, from, &to, 1, 1), seenAt)

		got := pool.Include([]common.Hash{hashA, hashB}, seenAt.Add(time.Second))
		if len(got) != 1 {
			t.Fatalf("events %d", len(got))
		}
		removed, ok := got[0].(event.MempoolTxRemoved)
		if !ok || removed.Reason != event.MempoolReasonIncluded || removed.TxID != hashA.Hex() {
			t.Fatalf("removed %+v", got[0])
		}
		if again := pool.Include([]common.Hash{hashA}, seenAt.Add(2*time.Second)); len(again) != 0 {
			t.Fatalf("second include %+v", again)
		}
	})

	t.Run("should drop missing hashes and expire stale ones", func(t *testing.T) {
		pool := NewPool("eip155:1", Options{TTL: time.Minute, MaxPending: 8})
		_ = pool.Observe(pending(hashA, from, &to, 1, 1), seenAt)
		_ = pool.Observe(pending(hashB, from, &to, 2, 1), seenAt)

		dropped := pool.Drop(hashA, seenAt.Add(time.Second))
		if len(dropped) != 1 {
			t.Fatalf("drop %d", len(dropped))
		}
		removed := dropped[0].(event.MempoolTxRemoved)
		if removed.Reason != event.MempoolReasonDropped {
			t.Fatalf("reason %s", removed.Reason)
		}

		expired := pool.Expire(seenAt.Add(2 * time.Minute))
		if len(expired) != 1 {
			t.Fatalf("expire %d", len(expired))
		}
		got := expired[0].(event.MempoolTxRemoved)
		if got.TxID != hashB.Hex() || got.Reason != event.MempoolReasonExpired {
			t.Fatalf("expired %+v", got)
		}
	})
}

func pending(hash common.Hash, from common.Address, to *common.Address, nonce uint64, gasPrice int64) *evm.PendingTx {
	return &evm.PendingTx{
		Hash:     hash,
		From:     from,
		To:       to,
		Value:    big.NewInt(1),
		Nonce:    nonce,
		Gas:      21_000,
		GasPrice: big.NewInt(gasPrice),
	}
}
