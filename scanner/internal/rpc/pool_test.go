package rpc

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type fakeCaller struct {
	name    string
	err     error
	calls   atomic.Int64
	methods []string
	delay   time.Duration
}

func (c *fakeCaller) Call(ctx context.Context, _ any, method string, _ ...any) error {
	c.calls.Add(1)
	c.methods = append(c.methods, method)
	if c.delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.delay):
		}
	}
	if c.err != nil {
		return c.err
	}
	return nil
}

func TestPool(t *testing.T) {
	ctx := t.Context()

	t.Run("should call the first healthy endpoint", func(t *testing.T) {
		first := &fakeCaller{name: "a"}
		second := &fakeCaller{name: "b"}
		pool, err := NewPool([]Endpoint{{
			Name: "a", Caller: first, MaxRPS: 100,
		}, {
			Name: "b", Caller: second, MaxRPS: 100,
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Call(ctx, nil, "eth_blockNumber"); err != nil {
			t.Fatal(err)
		}
		if first.calls.Load() != 1 || second.calls.Load() != 0 {
			t.Fatalf("calls first=%d second=%d", first.calls.Load(), second.calls.Load())
		}
	})

	t.Run("should fail over to the next endpoint when the first fails", func(t *testing.T) {
		first := &fakeCaller{name: "a", err: errors.New("timeout")}
		second := &fakeCaller{name: "b"}
		pool, err := NewPool([]Endpoint{{
			Name: "a", Caller: first, MaxRPS: 100,
		}, {
			Name: "b", Caller: second, MaxRPS: 100,
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Call(ctx, nil, "eth_getBlockByHash", "0xabc", false); err != nil {
			t.Fatal(err)
		}
		if first.calls.Load() != 1 || second.calls.Load() != 1 {
			t.Fatalf("calls first=%d second=%d", first.calls.Load(), second.calls.Load())
		}
	})

	t.Run("should log endpoint failover", func(t *testing.T) {
		first := &fakeCaller{name: "a", err: errors.New("timeout")}
		second := &fakeCaller{name: "b"}
		pool, err := NewPool([]Endpoint{{
			Name: "a", Caller: first, MaxRPS: 100,
		}, {
			Name: "b", Caller: second, MaxRPS: 100,
		}})
		if err != nil {
			t.Fatal(err)
		}
		var logs bytes.Buffer
		pool.SetLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
		if err := pool.Call(ctx, nil, "eth_blockNumber"); err != nil {
			t.Fatal(err)
		}
		got := logs.String()
		if !strings.Contains(got, `"msg":"rpc endpoint failed"`) || !strings.Contains(got, `"endpoint":"a"`) {
			t.Fatalf("logs %s", got)
		}
	})

	t.Run("should route trace methods only to endpoints that support traces", func(t *testing.T) {
		plain := &fakeCaller{name: "plain"}
		archive := &fakeCaller{name: "archive"}
		pool, err := NewPool([]Endpoint{{
			Name: "plain", Caller: plain, MaxRPS: 100,
		}, {
			Name: "archive", Caller: archive, MaxRPS: 100, SupportsTraces: true,
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.Call(ctx, nil, "debug_traceBlockByHash", "0xabc"); err != nil {
			t.Fatal(err)
		}
		if plain.calls.Load() != 0 || archive.calls.Load() != 1 {
			t.Fatalf("calls plain=%d archive=%d", plain.calls.Load(), archive.calls.Load())
		}
		if err := pool.Call(ctx, nil, "trace_block", "0xabc"); err != nil {
			t.Fatal(err)
		}
		if plain.calls.Load() != 0 || archive.calls.Load() != 2 {
			t.Fatalf("calls plain=%d archive=%d", plain.calls.Load(), archive.calls.Load())
		}
	})

	t.Run("should return ErrNoEndpoint when no eligible endpoint remains", func(t *testing.T) {
		plain := &fakeCaller{name: "plain"}
		pool, err := NewPool([]Endpoint{{
			Name: "plain", Caller: plain, MaxRPS: 100,
		}})
		if err != nil {
			t.Fatal(err)
		}
		err = pool.Call(ctx, nil, "debug_traceBlockByHash", "0xabc")
		if !errors.Is(err, ErrNoEndpoint) {
			t.Fatalf("expected ErrNoEndpoint, got %v", err)
		}
		if plain.calls.Load() != 0 {
			t.Fatalf("plain should not be called, got %d", plain.calls.Load())
		}
	})

	t.Run("should return ErrAllFailed when every eligible endpoint fails", func(t *testing.T) {
		first := &fakeCaller{name: "a", err: errors.New("down")}
		second := &fakeCaller{name: "b", err: errors.New("down")}
		pool, err := NewPool([]Endpoint{{
			Name: "a", Caller: first, MaxRPS: 100, SupportsTraces: true,
		}, {
			Name: "b", Caller: second, MaxRPS: 100, SupportsTraces: true,
		}})
		if err != nil {
			t.Fatal(err)
		}
		err = pool.Call(ctx, nil, "eth_blockNumber")
		if !errors.Is(err, ErrAllFailed) {
			t.Fatalf("expected ErrAllFailed, got %v", err)
		}
	})

	t.Run("should reject an empty pool", func(t *testing.T) {
		_, err := NewPool(nil)
		if !errors.Is(err, ErrNoEndpoint) {
			t.Fatalf("expected ErrNoEndpoint, got %v", err)
		}
	})

	t.Run("should enforce per-endpoint max RPS", func(t *testing.T) {
		caller := &fakeCaller{name: "slow"}
		pool, err := NewPool([]Endpoint{{
			Name: "slow", Caller: caller, MaxRPS: 2,
		}})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		for range 3 {
			if err := pool.Call(ctx, nil, "eth_blockNumber"); err != nil {
				t.Fatal(err)
			}
		}
		elapsed := time.Since(start)
		// 3 calls at 2 RPS need at least ~1s between first and third token.
		if elapsed < 900*time.Millisecond {
			t.Fatalf("expected rate limiting, finished in %s", elapsed)
		}
	})
}
