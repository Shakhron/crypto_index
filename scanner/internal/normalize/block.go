// Package normalize maps EVM tip data into bus block events.
package normalize

import (
	"encoding/json"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/evm"
)

// erc20TransferTopic is keccak256("Transfer(address,address,uint256)").
var erc20TransferTopic = common.HexToHash("0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")

// erc1155TransferSingleTopic is keccak256("TransferSingle(address,address,address,uint256,uint256)").
var erc1155TransferSingleTopic = common.HexToHash("0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62")

// erc1155TransferBatchTopic is keccak256("TransferBatch(address,address,address,uint256[],uint256[])").
var erc1155TransferBatchTopic = common.HexToHash("0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb")

// Block builds a [event.BlockAdded] from an EVM tip block and its side data.
//
// Native transfers come from successful txs with value > 0. Token and NFT
// transfers are decoded from receipt logs. Internal transfers are already
// filtered by the EVM client. Withdrawal amounts are converted from gwei to wei.
func Block(
	chain string,
	block *evm.Block,
	receipts []*types.Receipt,
	internals []evm.InternalTransfer,
) event.BlockAdded {
	transfers := make([]event.Transfer, 0)
	touched := newTouchedSet()
	receiptByTx := indexReceipts(receipts)

	transfers = appendTxTransfers(transfers, touched, block.Transactions, receiptByTx)
	transfers = appendInternalTransfers(transfers, touched, internals)
	transfers = appendWithdrawals(transfers, touched, block.Withdrawals)

	familyData, _ := json.Marshal(map[string]any{
		"receipts": receiptSummaries(receipts),
	})

	return event.BlockAdded{
		Envelope: event.Envelope{
			V:          event.SchemaVersion,
			Type:       event.TypeBlockAdded,
			Chain:      chain,
			Family:     event.FamilyEVM,
			ProducedAt: time.Now().UTC(),
		},
		Height:     block.Ref.Number,
		ID:         block.Ref.Hash.Hex(),
		ParentID:   block.Ref.ParentHash.Hex(),
		Timestamp:  block.Timestamp,
		Transfers:  transfers,
		Touched:    touched.values(),
		FamilyData: familyData,
	}
}

func indexReceipts(receipts []*types.Receipt) map[common.Hash]*types.Receipt {
	receiptByTx := make(map[common.Hash]*types.Receipt, len(receipts))
	for _, receipt := range receipts {
		if receipt != nil {
			receiptByTx[receipt.TxHash] = receipt
		}
	}
	return receiptByTx
}

func appendTxTransfers(
	transfers []event.Transfer,
	touched *touchedSet,
	txs []*evm.Transaction,
	receiptByTx map[common.Hash]*types.Receipt,
) []event.Transfer {
	for _, tx := range txs {
		if tx == nil {
			continue
		}
		touched.add(tx.From.Hex())
		if tx.To != nil {
			touched.add(tx.To.Hex())
		}
		receipt := receiptByTx[tx.Hash]
		if isSuccessful(receipt) && tx.Value != nil && tx.Value.Sign() > 0 {
			transfers = append(transfers, event.Transfer{
				Kind:   event.TransferKindNative,
				TxID:   tx.Hash.Hex(),
				From:   tx.From.Hex(),
				To:     optionalAddress(tx.To),
				Asset:  event.AssetNative,
				Amount: tx.Value.String(),
			})
		}
		if !isSuccessful(receipt) {
			continue
		}
		transfers = appendLogTransfers(transfers, touched, receipt.Logs)
	}
	return transfers
}

func appendLogTransfers(transfers []event.Transfer, touched *touchedSet, logs []*types.Log) []event.Transfer {
	for _, log := range logs {
		decoded := decodeLogTransfers(log)
		for _, xfer := range decoded {
			transfers = append(transfers, xfer)
			touched.add(xfer.From)
			if xfer.To != nil {
				touched.add(*xfer.To)
			}
			touched.add(log.Address.Hex())
		}
		if isERC1155(log) {
			touched.add(common.BytesToAddress(log.Topics[1].Bytes()).Hex())
		}
	}
	return transfers
}

func appendInternalTransfers(
	transfers []event.Transfer,
	touched *touchedSet,
	internals []evm.InternalTransfer,
) []event.Transfer {
	for _, internal := range internals {
		to := internal.To.Hex()
		familyData, _ := json.Marshal(map[string]any{
			"trace_address": internal.TraceAddress,
		})
		transfers = append(transfers, event.Transfer{
			Kind:       event.TransferKindInternal,
			TxID:       internal.TxHash.Hex(),
			From:       internal.From.Hex(),
			To:         &to,
			Asset:      event.AssetNative,
			Amount:     internal.Value.String(),
			FamilyData: familyData,
		})
		touched.add(internal.From.Hex())
		touched.add(to)
	}
	return transfers
}

func appendWithdrawals(
	transfers []event.Transfer,
	touched *touchedSet,
	withdrawals []*types.Withdrawal,
) []event.Transfer {
	for _, withdrawal := range withdrawals {
		if withdrawal == nil {
			continue
		}
		to := withdrawal.Address.Hex()
		amount := new(big.Int).SetUint64(withdrawal.Amount)
		amount.Mul(amount, big.NewInt(1e9)) // gwei → wei
		familyData, _ := json.Marshal(map[string]any{
			"withdrawal_index": withdrawal.Index,
			"validator_index":  withdrawal.Validator,
		})
		transfers = append(transfers, event.Transfer{
			Kind:       event.TransferKindWithdrawal,
			To:         &to,
			Asset:      event.AssetNative,
			Amount:     amount.String(),
			FamilyData: familyData,
		})
		touched.add(to)
	}
	return transfers
}

func isSuccessful(receipt *types.Receipt) bool {
	return receipt != nil && receipt.Status == types.ReceiptStatusSuccessful
}

func isERC1155(log *types.Log) bool {
	return log != nil && len(log.Topics) >= 4 &&
		(log.Topics[0] == erc1155TransferSingleTopic || log.Topics[0] == erc1155TransferBatchTopic)
}

func decodeLogTransfers(log *types.Log) []event.Transfer {
	if xfer, ok := decodeTransferLog(log); ok {
		return []event.Transfer{xfer}
	}
	return decodeERC1155(log)
}

func decodeERC1155(log *types.Log) []event.Transfer {
	if !isERC1155(log) {
		return nil
	}
	from := common.BytesToAddress(log.Topics[2].Bytes()).Hex()
	to := common.BytesToAddress(log.Topics[3].Bytes()).Hex()
	familyData, _ := json.Marshal(map[string]any{
		"log_index": log.Index,
		"operator":  common.BytesToAddress(log.Topics[1].Bytes()).Hex(),
	})
	if log.Topics[0] == erc1155TransferSingleTopic {
		if len(log.Data) < 64 {
			return nil
		}
		tokenID := new(big.Int).SetBytes(log.Data[:32]).String()
		amount := new(big.Int).SetBytes(log.Data[32:64])
		if amount.Sign() == 0 {
			return nil
		}
		return []event.Transfer{{
			Kind:       event.TransferKindNFT,
			TxID:       log.TxHash.Hex(),
			From:       from,
			To:         &to,
			Asset:      log.Address.Hex(),
			Amount:     amount.String(),
			TokenID:    &tokenID,
			FamilyData: familyData,
		}}
	}
	ids, ok := decodeUint256Array(log.Data, 0)
	if !ok {
		return nil
	}
	values, ok := decodeUint256Array(log.Data, 1)
	if !ok || len(ids) != len(values) {
		return nil
	}
	out := make([]event.Transfer, 0, len(ids))
	for i := range ids {
		if values[i].Sign() == 0 {
			continue
		}
		tokenID := ids[i].String()
		out = append(out, event.Transfer{
			Kind:       event.TransferKindNFT,
			TxID:       log.TxHash.Hex(),
			From:       from,
			To:         &to,
			Asset:      log.Address.Hex(),
			Amount:     values[i].String(),
			TokenID:    &tokenID,
			FamilyData: familyData,
		})
	}
	return out
}

func decodeUint256Array(data []byte, index int) ([]*big.Int, bool) {
	const word = 32
	if index < 0 || len(data) < (index+1)*word {
		return nil, false
	}
	offset := new(big.Int).SetBytes(data[index*word : (index+1)*word]).Uint64()
	if offset+uint64(word) > uint64(len(data)) {
		return nil, false
	}
	length := new(big.Int).SetBytes(data[offset : offset+uint64(word)]).Uint64()
	start := offset + uint64(word)
	end := start + length*uint64(word)
	if end > uint64(len(data)) {
		return nil, false
	}
	out := make([]*big.Int, 0, length)
	for i := uint64(0); i < length; i++ {
		from := start + i*uint64(word)
		out = append(out, new(big.Int).SetBytes(data[from:from+uint64(word)]))
	}
	return out, true
}

func decodeTransferLog(log *types.Log) (event.Transfer, bool) {
	if log == nil || len(log.Topics) < 3 || log.Topics[0] != erc20TransferTopic {
		return event.Transfer{}, false
	}
	from := common.BytesToAddress(log.Topics[1].Bytes()).Hex()
	to := common.BytesToAddress(log.Topics[2].Bytes()).Hex()
	familyData, _ := json.Marshal(map[string]any{
		"log_index": log.Index,
	})
	if len(log.Topics) >= 4 {
		tokenID := new(big.Int).SetBytes(log.Topics[3].Bytes()).String()
		return event.Transfer{
			Kind:       event.TransferKindNFT,
			TxID:       log.TxHash.Hex(),
			From:       from,
			To:         &to,
			Asset:      log.Address.Hex(),
			Amount:     "1",
			TokenID:    &tokenID,
			FamilyData: familyData,
		}, true
	}
	if len(log.Data) < 32 {
		return event.Transfer{}, false
	}
	amount := new(big.Int).SetBytes(log.Data[:32]).String()
	return event.Transfer{
		Kind:       event.TransferKindToken,
		TxID:       log.TxHash.Hex(),
		From:       from,
		To:         &to,
		Asset:      log.Address.Hex(),
		Amount:     amount,
		FamilyData: familyData,
	}, true
}

func optionalAddress(addr *common.Address) *string {
	if addr == nil {
		return nil
	}
	hex := addr.Hex()
	return &hex
}

type receiptSummary struct {
	TxHash  string `json:"tx_hash"`
	Status  uint64 `json:"status"`
	GasUsed uint64 `json:"gas_used"`
}

func receiptSummaries(receipts []*types.Receipt) []receiptSummary {
	out := make([]receiptSummary, 0, len(receipts))
	for _, receipt := range receipts {
		if receipt == nil {
			continue
		}
		out = append(out, receiptSummary{
			TxHash:  receipt.TxHash.Hex(),
			Status:  receipt.Status,
			GasUsed: receipt.GasUsed,
		})
	}
	return out
}

type touchedSet struct {
	order []string
	seen  map[string]struct{}
}

func newTouchedSet() *touchedSet {
	return &touchedSet{seen: make(map[string]struct{})}
}

func (s *touchedSet) add(addr string) {
	if addr == "" {
		return
	}
	if _, ok := s.seen[addr]; ok {
		return
	}
	s.seen[addr] = struct{}{}
	s.order = append(s.order, addr)
}

func (s *touchedSet) values() []string {
	if len(s.order) == 0 {
		return []string{}
	}
	return append([]string(nil), s.order...)
}
