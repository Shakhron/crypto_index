package head

import (
	"context"
	"errors"
	"testing"
	"time"

	"crypto_index/scanner/internal/canonical"
)

type fakeSubscriber struct {
	heads chan canonical.BlockRef
	errc  chan error
	err   error
}

func (s *fakeSubscriber) SubscribeNewHeads(context.Context) (<-chan canonical.BlockRef, <-chan error, error) {
	if s.err != nil {
		return nil, nil, s.err
	}
	return s.heads, s.errc, nil
}

func TestTracker(t *testing.T) {
	t.Run("should handle websocket heads and gap-fill missing heights", func(t *testing.T) {
		tip := newFakeTip()
		tip.setChain(1, 1)
		handler := &recordingHandler{}
		poller := NewPoller(tip, handler, Options{Interval: time.Hour, StartHeight: 1})
		sub := &fakeSubscriber{
			heads: make(chan canonical.BlockRef, 1),
			errc:  make(chan error, 1),
		}
		tracker := NewTracker(poller, sub)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- tracker.Run(ctx) }()

		deadline := time.Now().Add(2 * time.Second)
		for len(handler.snapshot()) < 1 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		tip.setChain(1, 3)
		sub.heads <- tip.header(3)

		for len(handler.snapshot()) < 3 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}

		refs := handler.snapshot()
		if poller.LastHeight() != 3 {
			t.Fatalf("last=%d refs=%#v", poller.LastHeight(), refs)
		}
		if len(refs) != 3 || refs[0].Number != 1 || refs[2].Number != 3 {
			t.Fatalf("refs %#v", refs)
		}
	})

	t.Run("should fall back to polling when subscribe fails", func(t *testing.T) {
		tip := newFakeTip()
		tip.setChain(10, 11)
		handler := &recordingHandler{}
		poller := NewPoller(tip, handler, Options{Interval: 20 * time.Millisecond, StartHeight: 10})
		tracker := NewTracker(poller, &fakeSubscriber{err: errors.New("ws down")})

		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		_ = tracker.Run(ctx)

		if poller.LastHeight() != 11 {
			t.Fatalf("expected poll fallback to reach 11, last=%d refs=%#v", poller.LastHeight(), handler.snapshot())
		}
	})
}
