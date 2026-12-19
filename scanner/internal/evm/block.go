package evm

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"

	"crypto_index/scanner/internal/canonical"
)

// Block is a normalized tip block body fetched by hash.
type Block struct {
	Ref          canonical.BlockRef
	Timestamp    uint64
	Transactions []*Transaction
	Withdrawals  []*types.Withdrawal
}

// Transaction is the subset of an EVM tx needed for normalization.
type Transaction struct {
	Hash  common.Hash
	From  common.Address
	To    *common.Address
	Value *big.Int
	Index uint64
}

// PendingTx is a mempool transaction looked up by hash.
type PendingTx struct {
	Hash                 common.Hash
	From                 common.Address
	To                   *common.Address
	Value                *big.Int
	Nonce                uint64
	Gas                  uint64
	GasPrice             *big.Int
	MaxFeePerGas         *big.Int
	MaxPriorityFeePerGas *big.Int
	Input                []byte
	Type                 uint8
	BlockHash            *common.Hash
}

type rpcBlock struct {
	Hash         common.Hash         `json:"hash"`
	ParentHash   common.Hash         `json:"parentHash"`
	Number       *hexutil.Big        `json:"number"`
	Timestamp    hexutil.Uint64      `json:"timestamp"`
	Transactions []rpcTransaction    `json:"transactions"`
	Withdrawals  []*types.Withdrawal `json:"withdrawals"`
}

type rpcTransaction struct {
	Hash             common.Hash     `json:"hash"`
	From             common.Address  `json:"from"`
	To               *common.Address `json:"to"`
	Value            *hexutil.Big    `json:"value"`
	TransactionIndex hexutil.Uint64  `json:"transactionIndex"`
}

// BlockByHash loads the full block body (transactions + withdrawals) by hash.
func (c *Client) BlockByHash(ctx context.Context, hash common.Hash) (*Block, error) {
	var raw json.RawMessage
	if err := c.pool.Call(ctx, &raw, "eth_getBlockByHash", hash, true); err != nil {
		return nil, fmt.Errorf("evm: block by hash %s: %w", hash, err)
	}
	if len(raw) == 0 || string(raw) == "null" {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, hash)
	}
	var decoded rpcBlock
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, fmt.Errorf("evm: decode block %s: %w", hash, err)
	}
	number := uint64(0)
	if decoded.Number != nil {
		number = decoded.Number.ToInt().Uint64()
	}
	block := &Block{
		Ref: canonical.BlockRef{
			Number:     number,
			Hash:       hash,
			ParentHash: decoded.ParentHash,
		},
		Timestamp:   uint64(decoded.Timestamp),
		Withdrawals: decoded.Withdrawals,
	}
	block.Transactions = make([]*Transaction, 0, len(decoded.Transactions))
	for _, tx := range decoded.Transactions {
		value := big.NewInt(0)
		if tx.Value != nil {
			value = tx.Value.ToInt()
		}
		block.Transactions = append(block.Transactions, &Transaction{
			Hash:  tx.Hash,
			From:  tx.From,
			To:    tx.To,
			Value: value,
			Index: uint64(tx.TransactionIndex),
		})
	}
	return block, nil
}
