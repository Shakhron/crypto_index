package mempool

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/evm"
)

type fakeLookup struct {
	mu  sync.Mutex
	txs map[common.Hash]*evm.PendingTx
	err error
}

func (f *fakeLookup) TransactionByHash(_ context.Context, hash common.Hash) (*evm.PendingTx, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	tx, ok := f.txs[hash]
	if !ok {
		return nil, evm.ErrNotFound
	}
	return tx, nil
}

func (f *fakeLookup) delete(hash common.Hash) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.txs, hash)
}

type recordingPublisher struct {
	mu     sync.Mutex
	events []any
}

func (p *recordingPublisher) Publish(_ context.Context, value any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, value)
	return nil
}

func (p *recordingPublisher) snapshot() []any {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]any(nil), p.events...)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type failingPendingSub struct {
	err error
}

func (s *failingPendingSub) SubscribePendingHashes(context.Context) (<-chan common.Hash, <-chan error, error) {
	return nil, nil, s.err
}

type fakeFilter struct{}

func (f *fakeFilter) NewPendingFilter(context.Context) (string, error) {
	return "0x1", nil
}

func (f *fakeFilter) PendingFilterChanges(context.Context, string) ([]common.Hash, error) {
	return nil, nil
}

type fakePendingSub struct {
	hashes chan common.Hash
	errc   chan error
}

func (s *fakePendingSub) SubscribePendingHashes(context.Context) (<-chan common.Hash, <-chan error, error) {
	return s.hashes, s.errc, nil
}

func TestWatcher(t *testing.T) {
	from := common.HexToAddress("0x0000000000000000000000000000000000000001")
	to := common.HexToAddress("0x0000000000000000000000000000000000000002")
	hash := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")

	t.Run("should lookup websocket hash and publish added", func(t *testing.T) {
		lookup := &fakeLookup{txs: map[common.Hash]*evm.PendingTx{
			hash: pending(hash, from, &to, 1, 1),
		}}
		pub := &recordingPublisher{}
		sub := &fakePendingSub{hashes: make(chan common.Hash, 1), errc: make(chan error, 1)}
		watcher := NewWatcher(NewPool("eip155:1", Options{TTL: time.Minute, MaxPending: 8}), lookup, pub, Options{
			TTL:          time.Minute,
			MaxPending:   8,
			PollInterval: time.Hour,
		})
		watcher.SetSubscriber(sub)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- watcher.Run(ctx) }()
		sub.hashes <- hash

		waitEvents(t, pub, 1)
		got := pub.snapshot()[0].(event.MempoolTxAdded)
		if got.TxID != hash.Hex() {
			t.Fatalf("tx %s", got.TxID)
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})

	t.Run("should skip hashes whose lookup is already mined or missing", func(t *testing.T) {
		mined := pending(hash, from, &to, 1, 1)
		block := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
		mined.BlockHash = &block
		lookup := &fakeLookup{txs: map[common.Hash]*evm.PendingTx{hash: mined}}
		pub := &recordingPublisher{}
		watcher := NewWatcher(NewPool("eip155:1", Options{TTL: time.Minute, MaxPending: 8}), lookup, pub, Options{
			PollInterval: time.Hour,
		})

		if err := watcher.HandleHash(t.Context(), hash); err != nil {
			t.Fatal(err)
		}
		missing := common.HexToHash("0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc")
		if err := watcher.HandleHash(t.Context(), missing); err != nil {
			t.Fatal(err)
		}
		if len(pub.snapshot()) != 0 {
			t.Fatalf("events %+v", pub.snapshot())
		}
	})

	t.Run("should publish included removal for tracked hashes", func(t *testing.T) {
		lookup := &fakeLookup{txs: map[common.Hash]*evm.PendingTx{
			hash: pending(hash, from, &to, 1, 1),
		}}
		pub := &recordingPublisher{}
		watcher := NewWatcher(NewPool("eip155:1", Options{TTL: time.Minute, MaxPending: 8}), lookup, pub, Options{
			PollInterval: time.Hour,
		})
		if err := watcher.HandleHash(t.Context(), hash); err != nil {
			t.Fatal(err)
		}
		if err := watcher.Include(t.Context(), []common.Hash{hash}); err != nil {
			t.Fatal(err)
		}
		got := pub.snapshot()
		if len(got) != 2 {
			t.Fatalf("events %d", len(got))
		}
		removed := got[1].(event.MempoolTxRemoved)
		if removed.Reason != event.MempoolReasonIncluded {
			t.Fatalf("reason %s", removed.Reason)
		}
	})

	t.Run("should drop tracked hash when sweep lookup misses", func(t *testing.T) {
		lookup := &fakeLookup{txs: map[common.Hash]*evm.PendingTx{
			hash: pending(hash, from, &to, 1, 1),
		}}
		pub := &recordingPublisher{}
		watcher := NewWatcher(NewPool("eip155:1", Options{TTL: time.Hour, MaxPending: 8}), lookup, pub, Options{
			TTL:          time.Hour,
			PollInterval: time.Hour,
		})
		if err := watcher.HandleHash(t.Context(), hash); err != nil {
			t.Fatal(err)
		}
		lookup.delete(hash)
		if err := watcher.Sweep(t.Context()); err != nil {
			t.Fatal(err)
		}
		got := pub.snapshot()
		removed := got[len(got)-1].(event.MempoolTxRemoved)
		if removed.Reason != event.MempoolReasonDropped {
			t.Fatalf("reason %s", removed.Reason)
		}
	})

	t.Run("should log lookup errors from the hash stream", func(t *testing.T) {
		lookup := &fakeLookup{txs: map[common.Hash]*evm.PendingTx{}, err: errors.New("rpc down")}
		pub := &recordingPublisher{}
		logs := &syncBuffer{}
		sub := &fakePendingSub{hashes: make(chan common.Hash, 1), errc: make(chan error, 1)}
		watcher := NewWatcher(NewPool("eip155:1", Options{TTL: time.Hour, MaxPending: 8}), lookup, pub, Options{
			PollInterval: time.Hour,
		})
		watcher.SetLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo})))
		watcher.SetSubscriber(sub)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- watcher.Run(ctx) }()
		sub.hashes <- hash

		waitLog(t, logs, "mempool lookup")
		if !strings.Contains(logs.String(), "rpc down") || !strings.Contains(logs.String(), hash.Hex()) {
			t.Fatalf("logs %q", logs.String())
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})

	t.Run("should log pending subscribe fallback to poll", func(t *testing.T) {
		lookup := &fakeLookup{txs: map[common.Hash]*evm.PendingTx{}}
		pub := &recordingPublisher{}
		logs := &syncBuffer{}
		watcher := NewWatcher(NewPool("eip155:1", Options{TTL: time.Hour, MaxPending: 8}), lookup, pub, Options{
			PollInterval: time.Hour,
		})
		watcher.SetLogger(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo})))
		watcher.SetSubscriber(&failingPendingSub{err: errors.New("ws down")})
		watcher.SetFilter(&fakeFilter{})

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- watcher.Run(ctx) }()

		waitLog(t, logs, "pending subscribe failed")
		if !strings.Contains(logs.String(), "ws down") {
			t.Fatalf("logs %q", logs.String())
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})

	t.Run("should keep tracked hash when sweep lookup fails", func(t *testing.T) {
		lookup := &fakeLookup{txs: map[common.Hash]*evm.PendingTx{
			hash: pending(hash, from, &to, 1, 1),
		}}
		pub := &recordingPublisher{}
		pool := NewPool("eip155:1", Options{TTL: time.Hour, MaxPending: 8})
		watcher := NewWatcher(pool, lookup, pub, Options{TTL: time.Hour, PollInterval: time.Hour})
		if err := watcher.HandleHash(t.Context(), hash); err != nil {
			t.Fatal(err)
		}
		lookup.err = errors.New("rpc down")
		if err := watcher.Sweep(t.Context()); err != nil {
			t.Fatal(err)
		}
		if pool.Len() != 1 {
			t.Fatalf("len %d", pool.Len())
		}
	})
}

func waitEvents(t *testing.T, pub *recordingPublisher, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(pub.snapshot()) >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d events, got %d", n, len(pub.snapshot()))
}

func waitLog(t *testing.T, logs *syncBuffer, needle string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logs.String(), needle) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for log %q, got %q", needle, logs.String())
}
