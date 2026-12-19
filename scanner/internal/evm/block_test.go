package evm

import (
	"encoding/json"
	"errors"
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

func TestBlockByHash(t *testing.T) {
	ctx := t.Context()
	blockHash := common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	parentHash := common.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000aa")
	txHash := common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222")
	from := common.HexToAddress("0x0000000000000000000000000000000000000001")
	to := common.HexToAddress("0x0000000000000000000000000000000000000002")

	t.Run("should load full block transactions by hash", func(t *testing.T) {
		blockJSON := mustJSON(t, map[string]any{
			"number":     "0x64",
			"hash":       blockHash.Hex(),
			"parentHash": parentHash.Hex(),
			"timestamp":  "0x10",
			"transactions": []map[string]any{{
				"hash":                 txHash.Hex(),
				"type":                 "0x2",
				"nonce":                "0x0",
				"gas":                  "0x5208",
				"maxFeePerGas":         "0x1",
				"maxPriorityFeePerGas": "0x1",
				"value":                "0x3e8",
				"input":                "0x",
				"from":                 from.Hex(),
				"to":                   to.Hex(),
				"chainId":              "0x1",
				"v":                    "0x0",
				"r":                    "0x1",
				"s":                    "0x1",
				"transactionIndex":     "0x0",
			}},
			"withdrawals": []map[string]any{{
				"index":          "0x0",
				"validatorIndex": "0x1",
				"address":        to.Hex(),
				"amount":         "0x64",
			}},
		})
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getBlockByHash": blockJSON,
		}}
		client := newTestClient(t, caller)

		block, err := client.BlockByHash(ctx, blockHash)
		if err != nil {
			t.Fatal(err)
		}
		if block.Ref.Number != 100 || block.Ref.Hash != blockHash || block.Ref.ParentHash != parentHash {
			t.Fatalf("ref %+v", block.Ref)
		}
		if block.Timestamp != 16 {
			t.Fatalf("timestamp %d", block.Timestamp)
		}
		if len(block.Transactions) != 1 {
			t.Fatalf("txs %d", len(block.Transactions))
		}
		tx := block.Transactions[0]
		if tx.Hash != txHash || tx.From != from || tx.To == nil || *tx.To != to {
			t.Fatalf("tx %+v", tx)
		}
		if tx.Value.Cmp(big.NewInt(1000)) != 0 || tx.Index != 0 {
			t.Fatalf("tx value/index %+v", tx)
		}
		if len(block.Withdrawals) != 1 || block.Withdrawals[0].Amount != 100 {
			t.Fatalf("withdrawals %+v", block.Withdrawals)
		}
	})

	t.Run("should return ErrNotFound for null block body", func(t *testing.T) {
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getBlockByHash": json.RawMessage(`null`),
		}}
		client := newTestClient(t, caller)
		_, err := client.BlockByHash(ctx, blockHash)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("got %v", err)
		}
	})
}

func TestInternalTransfers(t *testing.T) {
	ctx := t.Context()
	blockHash := common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	txHash := common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222")
	from := common.HexToAddress("0x0000000000000000000000000000000000000010")
	mid := common.HexToAddress("0x0000000000000000000000000000000000000020")
	to := common.HexToAddress("0x0000000000000000000000000000000000000030")

	t.Run("should keep only successful non-zero value calls", func(t *testing.T) {
		traceJSON := mustJSON(t, []map[string]any{{
			"txHash": txHash.Hex(),
			"result": map[string]any{
				"type":  "CALL",
				"from":  from.Hex(),
				"to":    mid.Hex(),
				"value": "0x0",
				"calls": []map[string]any{
					{
						"type":  "CALL",
						"from":  mid.Hex(),
						"to":    to.Hex(),
						"value": "0x64",
					},
					{
						"type":  "CALL",
						"from":  mid.Hex(),
						"to":    to.Hex(),
						"value": "0x1",
						"error": "execution reverted",
					},
					{
						"type":  "CALL",
						"from":  mid.Hex(),
						"to":    to.Hex(),
						"value": "0x0",
					},
				},
			},
		}})
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"debug_traceBlockByHash": traceJSON,
		}}
		client := newTestClient(t, caller)

		transfers, err := client.InternalTransfers(ctx, blockHash)
		if err != nil {
			t.Fatal(err)
		}
		if len(transfers) != 1 {
			t.Fatalf("got %d transfers: %+v", len(transfers), transfers)
		}
		tr := transfers[0]
		if tr.TxHash != txHash || tr.From != mid || tr.To != to || tr.Value.Cmp(big.NewInt(100)) != 0 {
			t.Fatalf("transfer %+v", tr)
		}
		if len(tr.TraceAddress) != 1 || tr.TraceAddress[0] != 0 {
			t.Fatalf("trace address %v", tr.TraceAddress)
		}
	})

	t.Run("should skip top-level value call that duplicates native transfer", func(t *testing.T) {
		traceJSON := mustJSON(t, []map[string]any{{
			"txHash": txHash.Hex(),
			"result": map[string]any{
				"type":  "CALL",
				"from":  from.Hex(),
				"to":    to.Hex(),
				"value": "0x64",
			},
		}})
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"debug_traceBlockByHash": traceJSON,
		}}
		client := newTestClient(t, caller)

		transfers, err := client.InternalTransfers(ctx, blockHash)
		if err != nil {
			t.Fatal(err)
		}
		if len(transfers) != 0 {
			t.Fatalf("expected no internal transfers for top-level call, got %+v", transfers)
		}
	})

	t.Run("should keep nested value call when top-level also moves value", func(t *testing.T) {
		traceJSON := mustJSON(t, []map[string]any{{
			"txHash": txHash.Hex(),
			"result": map[string]any{
				"type":  "CALL",
				"from":  from.Hex(),
				"to":    mid.Hex(),
				"value": "0x64",
				"calls": []map[string]any{{
					"type":  "CALL",
					"from":  mid.Hex(),
					"to":    to.Hex(),
					"value": "0x32",
				}},
			},
		}})
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"debug_traceBlockByHash": traceJSON,
		}}
		client := newTestClient(t, caller)

		transfers, err := client.InternalTransfers(ctx, blockHash)
		if err != nil {
			t.Fatal(err)
		}
		if len(transfers) != 1 {
			t.Fatalf("got %d transfers: %+v", len(transfers), transfers)
		}
		tr := transfers[0]
		if tr.From != mid || tr.To != to || tr.Value.Cmp(big.NewInt(50)) != 0 {
			t.Fatalf("transfer %+v", tr)
		}
		if len(tr.TraceAddress) != 1 || tr.TraceAddress[0] != 0 {
			t.Fatalf("trace address %v", tr.TraceAddress)
		}
	})
}
