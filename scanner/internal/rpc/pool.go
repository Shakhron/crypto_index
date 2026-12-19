// Package rpc provides a fail-over JSON-RPC client pool for EVM endpoints.
package rpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

var (
	// ErrNoEndpoint is returned when the pool has no endpoint eligible for a call.
	ErrNoEndpoint = errors.New("rpc: no eligible endpoint")
	// ErrAllFailed is returned when every eligible endpoint rejected the call.
	ErrAllFailed = errors.New("rpc: all endpoints failed")
)

// Caller performs a single JSON-RPC method invocation.
type Caller interface {
	Call(ctx context.Context, result any, method string, args ...any) error
}

// Endpoint is one node in the pool.
type Endpoint struct {
	Name           string
	Caller         Caller
	MaxRPS         int
	SupportsTraces bool
}

// Observer records one JSON-RPC attempt against an endpoint.
type Observer interface {
	ObserveRPC(endpoint, method string, duration time.Duration, err error)
}

// Pool fans JSON-RPC calls across endpoints with rate limits and fail-over.
//
// Pool is safe for concurrent use.
type Pool struct {
	endpoints []*managedEndpoint
	observer  Observer
	logger    *slog.Logger
}

// SetObserver attaches an optional metrics observer.
func (p *Pool) SetObserver(observer Observer) {
	p.observer = observer
}

// SetLogger attaches structured RPC failover logs.
func (p *Pool) SetLogger(logger *slog.Logger) {
	p.logger = logger
}

type managedEndpoint struct {
	Endpoint
	limiter *limiter
}

// NewPool builds a pool from the given endpoints.
func NewPool(endpoints []Endpoint) (*Pool, error) {
	if len(endpoints) == 0 {
		return nil, ErrNoEndpoint
	}
	managed := make([]*managedEndpoint, 0, len(endpoints))
	for i, endpoint := range endpoints {
		if endpoint.Caller == nil {
			return nil, fmt.Errorf("%w: endpoints[%d] has nil caller", ErrNoEndpoint, i)
		}
		if endpoint.Name == "" {
			return nil, fmt.Errorf("%w: endpoints[%d] has empty name", ErrNoEndpoint, i)
		}
		managed = append(managed, &managedEndpoint{
			Endpoint: endpoint,
			limiter:  newLimiter(endpoint.MaxRPS),
		})
	}
	return &Pool{endpoints: managed}, nil
}

// Call invokes method on the first eligible endpoint that succeeds.
//
// Trace methods (`trace_*`, `debug_*`) are sent only to endpoints with
// SupportsTraces. On transport/RPC errors the pool tries the next eligible
// endpoint. The result pointer is passed through unchanged.
func (p *Pool) Call(ctx context.Context, result any, method string, args ...any) error {
	needsTraces := requiresTraces(method)
	var failures []error
	tried := 0
	for _, endpoint := range p.endpoints {
		if needsTraces && !endpoint.SupportsTraces {
			continue
		}
		tried++
		if err := endpoint.limiter.wait(ctx); err != nil {
			return fmt.Errorf("rpc: rate limit %s: %w", endpoint.Name, err)
		}
		started := time.Now()
		err := endpoint.Caller.Call(ctx, result, method, args...)
		if p.observer != nil {
			p.observer.ObserveRPC(endpoint.Name, method, time.Since(started), err)
		}
		if err == nil {
			return nil
		}
		p.logWarn("rpc endpoint failed", err, "endpoint", endpoint.Name, "method", method)
		failures = append(failures, fmt.Errorf("%s: %w", endpoint.Name, err))
	}
	if tried == 0 {
		err := fmt.Errorf("%w: method %s", ErrNoEndpoint, method)
		p.logError("rpc no eligible endpoint", err, "method", method)
		return err
	}
	err := fmt.Errorf("%w: %w", ErrAllFailed, errors.Join(failures...))
	p.logError("rpc all endpoints failed", err, "method", method)
	return err
}

func (p *Pool) logWarn(msg string, err error, attrs ...any) {
	if p.logger == nil {
		return
	}
	p.logger.Warn(msg, append([]any{"err", err}, attrs...)...)
}

func (p *Pool) logError(msg string, err error, attrs ...any) {
	if p.logger == nil {
		return
	}
	p.logger.Error(msg, append([]any{"err", err}, attrs...)...)
}

func requiresTraces(method string) bool {
	return strings.HasPrefix(method, "trace_") || strings.HasPrefix(method, "debug_")
}
