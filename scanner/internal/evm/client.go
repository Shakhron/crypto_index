// Package evm fetches EVM chain data through the JSON-RPC pool.
package evm

import (
	"context"
	"errors"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"

	"crypto_index/scanner/internal/canonical"
	"crypto_index/scanner/internal/rpc"
)

// ErrNotFound is returned when the node has no block for the requested id.
var ErrNotFound = errors.New("evm: block not found")

// Client reads chain tip data via an [rpc.Pool].
//
// After a block number is known, prefer the *ByHash methods so results stay
// consistent across providers.
type Client struct {
	pool *rpc.Pool
}

// NewClient wraps pool with typed EVM helpers.
func NewClient(pool *rpc.Pool) *Client {
	if pool == nil {
		panic("evm: nil pool")
	}
	return &Client{pool: pool}
}

// BlockNumber returns the current head block number.
func (c *Client) BlockNumber(ctx context.Context) (uint64, error) {
	var number hexutil.Uint64
	if err := c.pool.Call(ctx, &number, "eth_blockNumber"); err != nil {
		return 0, fmt.Errorf("evm: block number: %w", err)
	}
	return uint64(number), nil
}

// HeaderByHash loads a header by hash and returns a canonical block ref.
//
// The returned hash is the requested hash (not recomputed), so callers can
// trust provider identity for that id.
func (c *Client) HeaderByHash(ctx context.Context, hash common.Hash) (canonical.BlockRef, error) {
	header, err := c.headerBy(ctx, "eth_getBlockByHash", hash)
	if err != nil {
		return canonical.BlockRef{}, err
	}
	return canonical.BlockRef{
		Number:     header.Number.Uint64(),
		Hash:       hash,
		ParentHash: header.ParentHash,
	}, nil
}

// HeaderByNumber loads a header by number.
//
// Use this only to discover a hash (gap fill). Fetch receipts and traces with
// the returned hash afterwards.
func (c *Client) HeaderByNumber(ctx context.Context, number uint64) (canonical.BlockRef, error) {
	return c.HeaderByNumberTag(ctx, hexutil.EncodeUint64(number))
}

// HeaderByNumberTag loads a header by block number or tag ("latest", "finalized").
func (c *Client) HeaderByNumberTag(ctx context.Context, numberOrTag string) (canonical.BlockRef, error) {
	header, err := c.headerBy(ctx, "eth_getBlockByNumber", numberOrTag)
	if err != nil {
		return canonical.BlockRef{}, err
	}
	return canonical.BlockRef{
		Number:     header.Number.Uint64(),
		Hash:       header.Hash(),
		ParentHash: header.ParentHash,
	}, nil
}

// BlockReceipts loads all receipts for the block with the given hash.
func (c *Client) BlockReceipts(ctx context.Context, hash common.Hash) ([]*types.Receipt, error) {
	var receipts []*types.Receipt
	if err := c.pool.Call(ctx, &receipts, "eth_getBlockReceipts", hash); err != nil {
		return nil, fmt.Errorf("evm: block receipts %s: %w", hash, err)
	}
	if receipts == nil {
		return nil, fmt.Errorf("%w: receipts %s", ErrNotFound, hash)
	}
	return receipts, nil
}

func (c *Client) headerBy(ctx context.Context, method string, id any) (*types.Header, error) {
	var header *types.Header
	if err := c.pool.Call(ctx, &header, method, id, false); err != nil {
		return nil, fmt.Errorf("evm: %s: %w", method, err)
	}
	if header == nil {
		return nil, ErrNotFound
	}
	if header.Number == nil {
		header.Number = new(big.Int)
	}
	return header, nil
}
