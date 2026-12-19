package evm

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"

	"crypto_index/scanner/internal/rpc"
)

type scriptCaller struct {
	byMethod map[string]json.RawMessage
	err      map[string]error
	calls    []string
}

func (c *scriptCaller) Call(_ context.Context, result any, method string, _ ...any) error {
	c.calls = append(c.calls, method)
	if err, ok := c.err[method]; ok {
		return err
	}
	raw, ok := c.byMethod[method]
	if !ok {
		return errors.New("unexpected method: " + method)
	}
	return json.Unmarshal(raw, result)
}

func newTestClient(t *testing.T, caller *scriptCaller) *Client {
	t.Helper()
	pool, err := rpc.NewPool([]rpc.Endpoint{{
		Name: "test", Caller: caller, MaxRPS: 100, SupportsTraces: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	return NewClient(pool)
}

func TestClient(t *testing.T) {
	ctx := t.Context()
	blockHash := common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	parentHash := common.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000aa")
	headerJSON := mustJSON(t, map[string]any{
		"number":           "0x64",
		"hash":             blockHash.Hex(),
		"parentHash":       parentHash.Hex(),
		"timestamp":        "0x1",
		"gasLimit":         "0x1",
		"gasUsed":          "0x0",
		"difficulty":       "0x0",
		"transactionsRoot": common.Hash{}.Hex(),
		"receiptsRoot":     common.Hash{}.Hex(),
		"stateRoot":        common.Hash{}.Hex(),
		"miner":            "0x0000000000000000000000000000000000000000",
		"extraData":        "0x",
		"nonce":            "0x0000000000000000",
		"mixHash":          common.Hash{}.Hex(),
		"sha3Uncles":       types.EmptyUncleHash.Hex(),
		"logsBloom":        hexutil.Encode(types.Bloom{}.Bytes()),
		"transactions":     []any{},
		"uncles":           []any{},
	})

	t.Run("should return current block number", func(t *testing.T) {
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_blockNumber": json.RawMessage(`"0x64"`),
		}}
		client := newTestClient(t, caller)
		number, err := client.BlockNumber(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if number != 100 {
			t.Fatalf("got %d", number)
		}
	})

	t.Run("should fetch header by hash for canonical follower", func(t *testing.T) {
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getBlockByHash": headerJSON,
		}}
		client := newTestClient(t, caller)
		ref, err := client.HeaderByHash(ctx, blockHash)
		if err != nil {
			t.Fatal(err)
		}
		if ref.Number != 100 || ref.Hash != blockHash || ref.ParentHash != parentHash {
			t.Fatalf("unexpected ref %+v", ref)
		}
	})

	t.Run("should fetch header by number then expose its hash", func(t *testing.T) {
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getBlockByNumber": headerJSON,
		}}
		client := newTestClient(t, caller)
		ref, err := client.HeaderByNumber(ctx, 100)
		if err != nil {
			t.Fatal(err)
		}
		if ref.Number != 100 || ref.ParentHash != parentHash || (ref.Hash == common.Hash{}) {
			t.Fatalf("unexpected ref %+v", ref)
		}
		if caller.calls[0] != "eth_getBlockByNumber" {
			t.Fatalf("method %s", caller.calls[0])
		}
	})

	t.Run("should fetch header by finalized tag", func(t *testing.T) {
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getBlockByNumber": headerJSON,
		}}
		client := newTestClient(t, caller)
		ref, err := client.HeaderByNumberTag(ctx, "finalized")
		if err != nil {
			t.Fatal(err)
		}
		if ref.Number != 100 {
			t.Fatalf("number %d", ref.Number)
		}
	})

	t.Run("should return ErrNotFound when block is null", func(t *testing.T) {
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getBlockByHash": json.RawMessage(`null`),
		}}
		client := newTestClient(t, caller)
		_, err := client.HeaderByHash(ctx, blockHash)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("should lookup pending transaction by hash", func(t *testing.T) {
		txHash := common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222")
		txJSON := mustJSON(t, map[string]any{
			"hash":     txHash.Hex(),
			"from":     "0x0000000000000000000000000000000000000001",
			"to":       "0x0000000000000000000000000000000000000002",
			"value":    "0x3e8",
			"nonce":    "0x7",
			"gas":      "0x5208",
			"gasPrice": "0x2",
			"input":    "0x",
			"type":     "0x0",
		})
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getTransactionByHash": txJSON,
		}}
		client := newTestClient(t, caller)
		tx, err := client.TransactionByHash(ctx, txHash)
		if err != nil {
			t.Fatal(err)
		}
		if tx.Hash != txHash || tx.Nonce != 7 || tx.Value.String() != "1000" || tx.To == nil {
			t.Fatalf("tx %+v", tx)
		}
		if caller.calls[0] != "eth_getTransactionByHash" {
			t.Fatalf("method %s", caller.calls[0])
		}
	})

	t.Run("should return ErrNotFound when pending transaction is null", func(t *testing.T) {
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getTransactionByHash": json.RawMessage(`null`),
		}}
		client := newTestClient(t, caller)
		_, err := client.TransactionByHash(ctx, blockHash)
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("should fetch receipts by block hash", func(t *testing.T) {
		receiptsJSON := mustJSON(t, []map[string]any{{
			"transactionHash":   common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222").Hex(),
			"transactionIndex":  "0x0",
			"blockHash":         blockHash.Hex(),
			"blockNumber":       "0x64",
			"from":              "0x0000000000000000000000000000000000000001",
			"to":                "0x0000000000000000000000000000000000000002",
			"cumulativeGasUsed": "0x5208",
			"gasUsed":           "0x5208",
			"contractAddress":   nil,
			"logs":              []any{},
			"logsBloom":         hexutil.Encode(types.Bloom{}.Bytes()),
			"status":            "0x1",
			"effectiveGasPrice": "0x1",
			"type":              "0x2",
		}})
		caller := &scriptCaller{byMethod: map[string]json.RawMessage{
			"eth_getBlockReceipts": receiptsJSON,
		}}
		client := newTestClient(t, caller)
		receipts, err := client.BlockReceipts(ctx, blockHash)
		if err != nil {
			t.Fatal(err)
		}
		if len(receipts) != 1 || receipts[0].Status != 1 || receipts[0].GasUsed != 21000 {
			t.Fatalf("unexpected receipts %+v", receipts)
		}
	})
}

func mustJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
