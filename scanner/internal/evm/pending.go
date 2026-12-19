package evm

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

type rpcPendingTx struct {
	Hash                 common.Hash     `json:"hash"`
	From                 common.Address  `json:"from"`
	To                   *common.Address `json:"to"`
	Value                *hexutil.Big    `json:"value"`
	Nonce                hexutil.Uint64  `json:"nonce"`
	Gas                  hexutil.Uint64  `json:"gas"`
	GasPrice             *hexutil.Big    `json:"gasPrice"`
	MaxFeePerGas         *hexutil.Big    `json:"maxFeePerGas"`
	MaxPriorityFeePerGas *hexutil.Big    `json:"maxPriorityFeePerGas"`
	Input                hexutil.Bytes   `json:"input"`
	Type                 hexutil.Uint64  `json:"type"`
	BlockHash            *common.Hash    `json:"blockHash"`
}

// TransactionByHash loads a transaction by hash for mempool lookup.
func (c *Client) TransactionByHash(ctx context.Context, hash common.Hash) (*PendingTx, error) {
	var raw json.RawMessage
	if err := c.pool.Call(ctx, &raw, "eth_getTransactionByHash", hash); err != nil {
		return nil, fmt.Errorf("evm: tx by hash %s: %w", hash, err)
	}
	if len(raw) == 0 || string(raw) == "null" {
		return nil, fmt.Errorf("%w: tx %s", ErrNotFound, hash)
	}
	var decoded rpcPendingTx
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, fmt.Errorf("evm: decode tx %s: %w", hash, err)
	}
	tx, err := pendingFromRPC(hash, decoded)
	if err != nil {
		return nil, err
	}
	return tx, nil
}

// NewPendingFilter installs an HTTP pending-transaction filter.
func (c *Client) NewPendingFilter(ctx context.Context) (string, error) {
	var id string
	if err := c.pool.Call(ctx, &id, "eth_newPendingTransactionFilter"); err != nil {
		return "", fmt.Errorf("evm: pending filter: %w", err)
	}
	if id == "" {
		return "", fmt.Errorf("evm: empty pending filter id")
	}
	return id, nil
}

// PendingFilterChanges returns hashes observed since the last filter poll.
func (c *Client) PendingFilterChanges(ctx context.Context, filterID string) ([]common.Hash, error) {
	var hashes []common.Hash
	if err := c.pool.Call(ctx, &hashes, "eth_getFilterChanges", filterID); err != nil {
		return nil, fmt.Errorf("evm: pending filter changes: %w", err)
	}
	return hashes, nil
}

func pendingFromRPC(requested common.Hash, decoded rpcPendingTx) (*PendingTx, error) {
	if decoded.Type > math.MaxUint8 {
		return nil, fmt.Errorf("evm: tx type %d overflows uint8", decoded.Type)
	}
	value := big.NewInt(0)
	if decoded.Value != nil {
		value = decoded.Value.ToInt()
	}
	hash := decoded.Hash
	if hash == (common.Hash{}) {
		hash = requested
	}
	tx := &PendingTx{
		Hash:      hash,
		From:      decoded.From,
		To:        decoded.To,
		Value:     value,
		Nonce:     uint64(decoded.Nonce),
		Gas:       uint64(decoded.Gas),
		Input:     append([]byte(nil), decoded.Input...),
		Type:      uint8(decoded.Type),
		BlockHash: decoded.BlockHash,
	}
	if decoded.GasPrice != nil {
		tx.GasPrice = decoded.GasPrice.ToInt()
	}
	if decoded.MaxFeePerGas != nil {
		tx.MaxFeePerGas = decoded.MaxFeePerGas.ToInt()
	}
	if decoded.MaxPriorityFeePerGas != nil {
		tx.MaxPriorityFeePerGas = decoded.MaxPriorityFeePerGas.ToInt()
	}
	if tx.BlockHash != nil && *tx.BlockHash == (common.Hash{}) {
		tx.BlockHash = nil
	}
	return tx, nil
}
