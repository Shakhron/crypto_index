package head

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/scanner/internal/canonical"
)

type fakeTip struct {
	mu      sync.Mutex
	latest  uint64
	headers map[uint64]canonical.BlockRef
	err     error
	calls   []uint64
}

func newFakeTip() *fakeTip {
	return &fakeTip{headers: map[uint64]canonical.BlockRef{}}
}

func (t *fakeTip) BlockNumber(context.Context) (uint64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return 0, t.err
	}
	return t.latest, nil
}

func (t *fakeTip) HeaderByNumber(_ context.Context, number uint64) (canonical.BlockRef, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.calls = append(t.calls, number)
	if t.err != nil {
		return canonical.BlockRef{}, t.err
	}
	ref, ok := t.headers[number]
	if !ok {
		return canonical.BlockRef{}, errors.New("missing header")
	}
	return ref, nil
}

func (t *fakeTip) setChain(from, to uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var parent common.Hash
	for n := from; n <= to; n++ {
		ref := canonical.BlockRef{Number: n, Hash: hashOf(n), ParentHash: parent}
		t.headers[n] = ref
		parent = ref.Hash
	}
	t.latest = to
}

func (t *fakeTip) header(number uint64) canonical.BlockRef {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.headers[number]
}

func hashOf(number uint64) common.Hash {
	var hash common.Hash
	hash[0] = 1
	binary.BigEndian.PutUint64(hash[24:], number)
	return hash
}

type recordingHandler struct {
	mu   sync.Mutex
	refs []canonical.BlockRef
	err  error
}

func (h *recordingHandler) HandleHead(_ context.Context, ref canonical.BlockRef) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.err != nil {
		return h.err
	}
	h.refs = append(h.refs, ref)
	return nil
}

func (h *recordingHandler) snapshot() []canonical.BlockRef {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]canonical.BlockRef, len(h.refs))
	copy(out, h.refs)
	return out
}

func TestPoller(t *testing.T) {
	t.Run("should gap-fill from start height through latest", func(t *testing.T) {
		tip := newFakeTip()
		tip.setChain(10, 12)
		handler := &recordingHandler{}
		poller := NewPoller(tip, handler, Options{
			Interval:    time.Hour, // not used in PollOnce
			StartHeight: 10,
		})

		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(handler.refs) != 3 {
			t.Fatalf("refs %#v", handler.refs)
		}
		if handler.refs[0].Number != 10 || handler.refs[2].Number != 12 {
			t.Fatalf("order %#v", handler.refs)
		}
		if tip.calls[0] != 10 || tip.calls[2] != 12 {
			t.Fatalf("header calls %v", tip.calls)
		}
	})

	t.Run("should continue from last processed height on next poll", func(t *testing.T) {
		tip := newFakeTip()
		tip.setChain(1, 2)
		handler := &recordingHandler{}
		poller := NewPoller(tip, handler, Options{StartHeight: 1, Interval: time.Hour})
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		handler.refs = nil
		tip.setChain(1, 4)
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(handler.refs) != 2 || handler.refs[0].Number != 3 || handler.refs[1].Number != 4 {
			t.Fatalf("refs %#v", handler.refs)
		}
	})

	t.Run("should start at latest when StartHeight is zero", func(t *testing.T) {
		tip := newFakeTip()
		tip.setChain(50, 52)
		handler := &recordingHandler{}
		poller := NewPoller(tip, handler, Options{Interval: time.Hour})
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(handler.refs) != 1 || handler.refs[0].Number != 52 {
			t.Fatalf("expected tip only, got %#v", handler.refs)
		}
	})

	t.Run("should resume after a restored height", func(t *testing.T) {
		tip := newFakeTip()
		tip.setChain(1, 5)
		handler := &recordingHandler{}
		poller := NewPoller(tip, handler, Options{Interval: time.Hour})
		poller.ResumeFrom(3)
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(handler.refs) != 2 || handler.refs[0].Number != 4 || handler.refs[1].Number != 5 {
			t.Fatalf("refs %#v", handler.refs)
		}
	})

	t.Run("should stop gap fill when handler fails", func(t *testing.T) {
		tip := newFakeTip()
		tip.setChain(1, 3)
		handler := &recordingHandler{err: errors.New("boom")}
		poller := NewPoller(tip, handler, Options{StartHeight: 1, Interval: time.Hour})
		err := poller.PollOnce(t.Context())
		if err == nil {
			t.Fatal("expected error")
		}
		if poller.LastHeight() != 0 {
			t.Fatalf("should not advance past failure, last=%d", poller.LastHeight())
		}
	})
}
