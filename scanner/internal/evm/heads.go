package evm

import (
	"context"
	"fmt"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	gethrpc "github.com/ethereum/go-ethereum/rpc"

	"crypto_index/scanner/internal/canonical"
)

// HeadSubscriber streams newHeads over a websocket JSON-RPC connection.
type HeadSubscriber struct {
	client *gethrpc.Client
}

// DialHeads opens a websocket client for newHeads subscriptions.
func DialHeads(ctx context.Context, wsURL string) (*HeadSubscriber, error) {
	if wsURL == "" {
		return nil, fmt.Errorf("evm: empty websocket url")
	}
	client, err := gethrpc.DialOptions(ctx, wsURL)
	if err != nil {
		return nil, fmt.Errorf("evm: dial ws: %w", err)
	}
	return &HeadSubscriber{client: client}, nil
}

// Close closes the websocket client.
func (s *HeadSubscriber) Close() {
	if s != nil && s.client != nil {
		s.client.Close()
	}
}

// SubscribePendingHashes streams pending transaction hashes (not full bodies).
func (s *HeadSubscriber) SubscribePendingHashes(ctx context.Context) (<-chan common.Hash, <-chan error, error) {
	hashes := make(chan common.Hash, 64)
	sub, err := s.client.EthSubscribe(ctx, hashes, "newPendingTransactions")
	if err != nil {
		return nil, nil, fmt.Errorf("evm: subscribe pending hashes: %w", err)
	}
	out := make(chan common.Hash, 64)
	errc := make(chan error, 1)
	go pumpPending(ctx, sub, hashes, out, errc)
	return out, errc, nil
}

func pumpPending(
	ctx context.Context,
	sub headSubscription,
	in <-chan common.Hash,
	out chan<- common.Hash,
	errc chan<- error,
) {
	defer close(out)
	defer close(errc)
	defer sub.Unsubscribe()
	for {
		select {
		case <-ctx.Done():
			return
		case err := <-sub.Err():
			if err != nil {
				errc <- err
			}
			return
		case hash, ok := <-in:
			if !ok {
				return
			}
			if hash == (common.Hash{}) {
				continue
			}
			out <- hash
		}
	}
}

// SubscribeNewHeads implements head subscription using eth_subscribe newHeads.
func (s *HeadSubscriber) SubscribeNewHeads(ctx context.Context) (<-chan canonical.BlockRef, <-chan error, error) {
	headers := make(chan *types.Header, 16)
	sub, err := s.client.EthSubscribe(ctx, headers, "newHeads")
	if err != nil {
		return nil, nil, fmt.Errorf("evm: subscribe newHeads: %w", err)
	}
	heads := make(chan canonical.BlockRef, 16)
	errc := make(chan error, 1)
	go pumpHeads(ctx, sub, headers, heads, errc)
	return heads, errc, nil
}

type headSubscription interface {
	Err() <-chan error
	Unsubscribe()
}

func pumpHeads(
	ctx context.Context,
	sub headSubscription,
	headers <-chan *types.Header,
	heads chan<- canonical.BlockRef,
	errc chan<- error,
) {
	defer close(heads)
	defer close(errc)
	defer sub.Unsubscribe()
	for {
		select {
		case <-ctx.Done():
			return
		case err := <-sub.Err():
			if err != nil {
				errc <- err
			}
			return
		case header, ok := <-headers:
			if !ok {
				return
			}
			if header == nil || header.Number == nil {
				continue
			}
			heads <- canonical.BlockRef{
				Number:     header.Number.Uint64(),
				Hash:       header.Hash(),
				ParentHash: header.ParentHash,
			}
		}
	}
}

// FirstWSURL returns the first non-empty websocket URL from chain endpoints.
func FirstWSURL(urls []string) string {
	for _, url := range urls {
		if url != "" {
			return url
		}
	}
	return ""
}
