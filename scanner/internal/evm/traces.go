package evm

import (
	"context"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

// InternalTransfer is a successful internal call that moved non-zero value.
type InternalTransfer struct {
	TxHash       common.Hash
	From         common.Address
	To           common.Address
	Value        *big.Int
	TraceAddress []uint32
}

type traceTxResult struct {
	TxHash common.Hash `json:"txHash"`
	Result *callFrame  `json:"result"`
}

type callFrame struct {
	Type  string         `json:"type"`
	From  common.Address `json:"from"`
	To    common.Address `json:"to"`
	Value *hexutil.Big   `json:"value"`
	Error string         `json:"error"`
	Calls []callFrame    `json:"calls"`
}

// InternalTransfers loads debug_traceBlockByHash (callTracer) and keeps only
// successful nested frames with value > 0. The top-level call is skipped:
// its value is already the transaction native transfer. Full call trees are
// not returned.
func (c *Client) InternalTransfers(ctx context.Context, hash common.Hash) ([]InternalTransfer, error) {
	var traces []traceTxResult
	config := map[string]any{
		"tracer": "callTracer",
		"tracerConfig": map[string]any{
			"onlyTopCall": false,
		},
	}
	if err := c.pool.Call(ctx, &traces, "debug_traceBlockByHash", hash, config); err != nil {
		return nil, fmt.Errorf("evm: trace block %s: %w", hash, err)
	}
	out := make([]InternalTransfer, 0)
	for _, tx := range traces {
		if tx.Result == nil {
			continue
		}
		out = append(out, collectValueTransfers(tx.TxHash, *tx.Result, nil)...)
	}
	return out, nil
}

func collectValueTransfers(txHash common.Hash, frame callFrame, path []uint32) []InternalTransfer {
	var out []InternalTransfer
	if len(path) > 0 && frame.Error == "" && frame.Value != nil && frame.Value.ToInt().Sign() > 0 {
		value := new(big.Int).Set(frame.Value.ToInt())
		traceAddress := append([]uint32(nil), path...)
		out = append(out, InternalTransfer{
			TxHash:       txHash,
			From:         frame.From,
			To:           frame.To,
			Value:        value,
			TraceAddress: traceAddress,
		})
	}
	for i, child := range frame.Calls {
		childPath := append(append([]uint32(nil), path...), uint32(i)) // index in call tree
		out = append(out, collectValueTransfers(txHash, child, childPath)...)
	}
	return out
}
