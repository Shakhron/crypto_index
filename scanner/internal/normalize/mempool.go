package normalize

import (
	"bytes"
	"encoding/json"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/evm"
)

// erc20TransferSelector is transfer(address,uint256).
var erc20TransferSelector = []byte{0xa9, 0x05, 0x9c, 0xbb}

// erc20TransferFromSelector is transferFrom(address,address,uint256).
var erc20TransferFromSelector = []byte{0x23, 0xb8, 0x72, 0xdd}

const (
	selectorLen      = 4
	abiWordLen       = 32
	abiAddressSkip   = 12
	erc20TransferLen = selectorLen + abiWordLen*2
	erc20FromLen     = selectorLen + abiWordLen*3
)

// MempoolAdded builds a [event.MempoolTxAdded] from a pending EVM transaction.
//
// Native value is emitted when amount > 0. Token transfers are best-effort
// decodes of ERC-20 transfer / transferFrom calldata. Logs and traces are
// unavailable until inclusion.
func MempoolAdded(chain string, tx *evm.PendingTx, firstSeen time.Time) event.MempoolTxAdded {
	transfers, touched := pendingTransfers(tx)
	return event.MempoolTxAdded{
		Envelope: event.Envelope{
			V:          event.SchemaVersion,
			Type:       event.TypeMempoolTxAdded,
			Chain:      chain,
			Family:     event.FamilyEVM,
			ProducedAt: time.Now().UTC(),
		},
		TxID:        tx.Hash.Hex(),
		From:        tx.From.Hex(),
		To:          optionalAddress(tx.To),
		Touched:     touched,
		Transfers:   transfers,
		FirstSeenAt: firstSeen.UTC(),
		FamilyData:  pendingFamilyData(tx),
	}
}

func pendingTransfers(tx *evm.PendingTx) ([]event.Transfer, []string) {
	touched := newTouchedSet()
	touched.add(tx.From.Hex())
	if tx.To != nil {
		touched.add(tx.To.Hex())
	}
	transfers := make([]event.Transfer, 0)
	if tx.Value != nil && tx.Value.Sign() > 0 {
		transfers = append(transfers, event.Transfer{
			Kind:   event.TransferKindNative,
			TxID:   tx.Hash.Hex(),
			From:   tx.From.Hex(),
			To:     optionalAddress(tx.To),
			Asset:  event.AssetNative,
			Amount: tx.Value.String(),
		})
	}
	if token, ok := decodePendingToken(tx); ok {
		transfers = append(transfers, token)
		touched.add(token.From)
		if token.To != nil {
			touched.add(*token.To)
		}
		touched.add(token.Asset)
	}
	return transfers, touched.values()
}

func decodePendingToken(tx *evm.PendingTx) (event.Transfer, bool) {
	if tx.To == nil || len(tx.Input) < selectorLen {
		return event.Transfer{}, false
	}
	selector := tx.Input[:selectorLen]
	switch {
	case bytes.Equal(selector, erc20TransferSelector) && len(tx.Input) >= erc20TransferLen:
		to := common.BytesToAddress(tx.Input[selectorLen+abiAddressSkip : selectorLen+abiWordLen]).Hex()
		amount := new(big.Int).SetBytes(tx.Input[selectorLen+abiWordLen : selectorLen+abiWordLen*2]).String()
		return event.Transfer{
			Kind:   event.TransferKindToken,
			TxID:   tx.Hash.Hex(),
			From:   tx.From.Hex(),
			To:     &to,
			Asset:  tx.To.Hex(),
			Amount: amount,
		}, true
	case bytes.Equal(selector, erc20TransferFromSelector) && len(tx.Input) >= erc20FromLen:
		from := common.BytesToAddress(tx.Input[selectorLen+abiAddressSkip : selectorLen+abiWordLen]).Hex()
		to := common.BytesToAddress(tx.Input[selectorLen+abiWordLen+abiAddressSkip : selectorLen+abiWordLen*2]).Hex()
		amount := new(big.Int).SetBytes(tx.Input[selectorLen+abiWordLen*2 : selectorLen+abiWordLen*3]).String()
		return event.Transfer{
			Kind:   event.TransferKindToken,
			TxID:   tx.Hash.Hex(),
			From:   from,
			To:     &to,
			Asset:  tx.To.Hex(),
			Amount: amount,
		}, true
	default:
		return event.Transfer{}, false
	}
}

func pendingFamilyData(tx *evm.PendingTx) json.RawMessage {
	payload := map[string]any{
		"nonce": tx.Nonce,
		"gas":   tx.Gas,
		"type":  tx.Type,
	}
	if tx.GasPrice != nil {
		payload["gas_price"] = tx.GasPrice.String()
	}
	if tx.MaxFeePerGas != nil {
		payload["max_fee_per_gas"] = tx.MaxFeePerGas.String()
	}
	if tx.MaxPriorityFeePerGas != nil {
		payload["max_priority_fee_per_gas"] = tx.MaxPriorityFeePerGas.String()
	}
	raw, _ := json.Marshal(payload)
	return raw
}
