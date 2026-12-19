package ingest

import (
	"context"
	"fmt"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"crypto_index/scanner/internal/canonical"
	"crypto_index/scanner/internal/evm"
)

// EVMSource adapts [evm.Client] to [BlockSource].
type EVMSource struct {
	client *evm.Client
}

// NewEVMSource wraps client as a [BlockSource].
func NewEVMSource(client *evm.Client) *EVMSource {
	if client == nil {
		panic("ingest: nil evm client")
	}
	return &EVMSource{client: client}
}

// HeaderByHash implements [canonical.HeaderSource].
func (s *EVMSource) HeaderByHash(ctx context.Context, hash common.Hash) (canonical.BlockRef, error) {
	return s.client.HeaderByHash(ctx, hash)
}

// BlockByHash implements [BlockSource].
func (s *EVMSource) BlockByHash(ctx context.Context, hash common.Hash) (*evm.Block, error) {
	return s.client.BlockByHash(ctx, hash)
}

// BlockReceipts implements [BlockSource].
func (s *EVMSource) BlockReceipts(ctx context.Context, hash common.Hash) ([]*types.Receipt, error) {
	return s.client.BlockReceipts(ctx, hash)
}

// InternalTransfers implements [BlockSource].
func (s *EVMSource) InternalTransfers(ctx context.Context, hash common.Hash) ([]evm.InternalTransfer, error) {
	return s.client.InternalTransfers(ctx, hash)
}

// FinalizedHeader loads the node’s finalized block tag as a ref.
func (s *EVMSource) FinalizedHeader(ctx context.Context) (canonical.BlockRef, error) {
	ref, err := s.client.HeaderByNumberTag(ctx, "finalized")
	if err != nil {
		return canonical.BlockRef{}, fmt.Errorf("ingest: finalized: %w", err)
	}
	return ref, nil
}
