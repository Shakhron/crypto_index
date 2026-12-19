package normalize

import (
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/canonical"
	"crypto_index/scanner/internal/evm"
)

func TestBlock(t *testing.T) {
	const chain = "eip155:1"
	blockHash := common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	parentHash := common.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000aa")
	txHash := common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222")
	from := common.HexToAddress("0x0000000000000000000000000000000000000001")
	to := common.HexToAddress("0x0000000000000000000000000000000000000002")
	token := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	withdrawalAddr := common.HexToAddress("0x00000000000000000000000000000000000000bb")

	t.Run("should map native transfer internal withdrawal and ERC-20 Transfer", func(t *testing.T) {
		block := &evm.Block{
			Ref: canonical.BlockRef{
				Number:     100,
				Hash:       blockHash,
				ParentHash: parentHash,
			},
			Timestamp: 1_700_000_000,
			Transactions: []*evm.Transaction{{
				Hash:  txHash,
				From:  from,
				To:    &to,
				Value: big.NewInt(1_000),
				Index: 0,
			}},
			Withdrawals: []*types.Withdrawal{{
				Index:     1,
				Validator: 2,
				Address:   withdrawalAddr,
				Amount:    3_200_000_000, // gwei
			}},
		}
		receipts := []*types.Receipt{{
			TxHash:  txHash,
			Status:  types.ReceiptStatusSuccessful,
			GasUsed: 21_000,
			Logs: []*types.Log{{
				Address: token,
				Topics: []common.Hash{
					erc20TransferTopic,
					common.BytesToHash(from.Bytes()),
					common.BytesToHash(to.Bytes()),
				},
				Data:        common.LeftPadBytes(big.NewInt(50).Bytes(), 32),
				Index:       0,
				TxHash:      txHash,
				TxIndex:     0,
				BlockNumber: 100,
				BlockHash:   blockHash,
			}},
		}}
		internals := []evm.InternalTransfer{{
			TxHash:       txHash,
			From:         from,
			To:           to,
			Value:        big.NewInt(7),
			TraceAddress: []uint32{0, 1},
		}}

		got := Block(chain, block, receipts, internals)

		if got.Type != event.TypeBlockAdded || got.Chain != chain || got.Family != event.FamilyEVM {
			t.Fatalf("envelope: %+v", got.Envelope)
		}
		if got.Height != 100 || got.ID != blockHash.Hex() || got.ParentID != parentHash.Hex() {
			t.Fatalf("ids: height=%d id=%s parent=%s", got.Height, got.ID, got.ParentID)
		}
		if got.Timestamp != 1_700_000_000 {
			t.Fatalf("timestamp %d", got.Timestamp)
		}

		assertTransfer(t, findKind(got.Transfers, event.TransferKindNative), event.Transfer{
			Kind:   event.TransferKindNative,
			TxID:   txHash.Hex(),
			From:   addrHex(from),
			To:     ptr(addrHex(to)),
			Asset:  event.AssetNative,
			Amount: "1000",
		})
		tokenXfer := findKind(got.Transfers, event.TransferKindToken)
		assertTransfer(t, tokenXfer, event.Transfer{
			Kind:   event.TransferKindToken,
			TxID:   txHash.Hex(),
			From:   addrHex(from),
			To:     ptr(addrHex(to)),
			Asset:  addrHex(token),
			Amount: "50",
		})
		if tokenXfer.FamilyData == nil {
			t.Fatal("token transfer missing family_data")
		}
		internal := findKind(got.Transfers, event.TransferKindInternal)
		assertTransfer(t, internal, event.Transfer{
			Kind:   event.TransferKindInternal,
			TxID:   txHash.Hex(),
			From:   addrHex(from),
			To:     ptr(addrHex(to)),
			Asset:  event.AssetNative,
			Amount: "7",
		})
		withdrawal := findKind(got.Transfers, event.TransferKindWithdrawal)
		assertTransfer(t, withdrawal, event.Transfer{
			Kind:   event.TransferKindWithdrawal,
			TxID:   "",
			From:   "",
			To:     ptr(addrHex(withdrawalAddr)),
			Asset:  event.AssetNative,
			Amount: "3200000000000000000", // gwei → wei
		})

		for _, want := range []string{addrHex(from), addrHex(to), addrHex(token), addrHex(withdrawalAddr)} {
			if !contains(got.Touched, want) {
				t.Fatalf("touched missing %s: %v", want, got.Touched)
			}
		}
		if got.FamilyData == nil {
			t.Fatal("expected block family_data")
		}
	})

	t.Run("should map ERC-721 Transfer with token_id", func(t *testing.T) {
		nft := common.HexToAddress("0x00000000000000000000000000000000000000cc")
		block := &evm.Block{
			Ref: canonical.BlockRef{Number: 1, Hash: blockHash, ParentHash: parentHash},
			Transactions: []*evm.Transaction{{
				Hash:  txHash,
				From:  from,
				To:    &nft,
				Value: big.NewInt(0),
				Index: 0,
			}},
		}
		tokenID := big.NewInt(42)
		receipts := []*types.Receipt{{
			TxHash: txHash,
			Status: types.ReceiptStatusSuccessful,
			Logs: []*types.Log{{
				Address: nft,
				Topics: []common.Hash{
					erc20TransferTopic,
					common.BytesToHash(from.Bytes()),
					common.BytesToHash(to.Bytes()),
					common.BigToHash(tokenID),
				},
				Data:    []byte{},
				Index:   0,
				TxHash:  txHash,
				TxIndex: 0,
			}},
		}}

		got := Block(chain, block, receipts, nil)
		nftXfer := findKind(got.Transfers, event.TransferKindNFT)
		if nftXfer.TokenID == nil || *nftXfer.TokenID != "42" {
			t.Fatalf("token_id: %+v", nftXfer.TokenID)
		}
		assertTransfer(t, nftXfer, event.Transfer{
			Kind:    event.TransferKindNFT,
			TxID:    txHash.Hex(),
			From:    addrHex(from),
			To:      ptr(addrHex(to)),
			Asset:   addrHex(nft),
			Amount:  "1",
			TokenID: ptr("42"),
		})
	})

	t.Run("should map ERC-1155 TransferSingle with amount and token_id", func(t *testing.T) {
		nft := common.HexToAddress("0x00000000000000000000000000000000000000dd")
		operator := common.HexToAddress("0x00000000000000000000000000000000000000ee")
		block := &evm.Block{
			Ref: canonical.BlockRef{Number: 1, Hash: blockHash, ParentHash: parentHash},
			Transactions: []*evm.Transaction{{
				Hash:  txHash,
				From:  from,
				To:    &nft,
				Value: big.NewInt(0),
				Index: 0,
			}},
		}
		data := append(common.LeftPadBytes(big.NewInt(7).Bytes(), 32), common.LeftPadBytes(big.NewInt(3).Bytes(), 32)...)
		receipts := []*types.Receipt{{
			TxHash: txHash,
			Status: types.ReceiptStatusSuccessful,
			Logs: []*types.Log{{
				Address: nft,
				Topics: []common.Hash{
					erc1155TransferSingleTopic,
					common.BytesToHash(operator.Bytes()),
					common.BytesToHash(from.Bytes()),
					common.BytesToHash(to.Bytes()),
				},
				Data:   data,
				Index:  1,
				TxHash: txHash,
			}},
		}}

		got := Block(chain, block, receipts, nil)
		nftXfer := findKind(got.Transfers, event.TransferKindNFT)
		assertTransfer(t, nftXfer, event.Transfer{
			Kind:    event.TransferKindNFT,
			TxID:    txHash.Hex(),
			From:    addrHex(from),
			To:      ptr(addrHex(to)),
			Asset:   addrHex(nft),
			Amount:  "3",
			TokenID: ptr("7"),
		})
		if !contains(got.Touched, addrHex(operator)) {
			t.Fatalf("operator not touched: %v", got.Touched)
		}
	})

	t.Run("should map ERC-1155 TransferBatch into one transfer per id", func(t *testing.T) {
		nft := common.HexToAddress("0x00000000000000000000000000000000000000dd")
		operator := common.HexToAddress("0x00000000000000000000000000000000000000ee")
		block := &evm.Block{
			Ref: canonical.BlockRef{Number: 1, Hash: blockHash, ParentHash: parentHash},
			Transactions: []*evm.Transaction{{
				Hash:  txHash,
				From:  from,
				To:    &nft,
				Value: big.NewInt(0),
				Index: 0,
			}},
		}
		receipts := []*types.Receipt{{
			TxHash: txHash,
			Status: types.ReceiptStatusSuccessful,
			Logs: []*types.Log{{
				Address: nft,
				Topics: []common.Hash{
					erc1155TransferBatchTopic,
					common.BytesToHash(operator.Bytes()),
					common.BytesToHash(from.Bytes()),
					common.BytesToHash(to.Bytes()),
				},
				Data:   erc1155BatchData([]uint64{1, 2}, []uint64{5, 9}),
				Index:  0,
				TxHash: txHash,
			}},
		}}

		got := Block(chain, block, receipts, nil)
		nfts := findAllKind(got.Transfers, event.TransferKindNFT)
		if len(nfts) != 2 {
			t.Fatalf("got %d nft transfers: %+v", len(nfts), nfts)
		}
		assertTransfer(t, nfts[0], event.Transfer{
			Kind:    event.TransferKindNFT,
			TxID:    txHash.Hex(),
			From:    addrHex(from),
			To:      ptr(addrHex(to)),
			Asset:   addrHex(nft),
			Amount:  "5",
			TokenID: ptr("1"),
		})
		assertTransfer(t, nfts[1], event.Transfer{
			Kind:    event.TransferKindNFT,
			TxID:    txHash.Hex(),
			From:    addrHex(from),
			To:      ptr(addrHex(to)),
			Asset:   addrHex(nft),
			Amount:  "9",
			TokenID: ptr("2"),
		})
	})

	t.Run("should skip failed receipt token logs and zero-value native", func(t *testing.T) {
		block := &evm.Block{
			Ref: canonical.BlockRef{Number: 1, Hash: blockHash, ParentHash: parentHash},
			Transactions: []*evm.Transaction{{
				Hash:  txHash,
				From:  from,
				To:    &to,
				Value: big.NewInt(0),
				Index: 0,
			}},
		}
		receipts := []*types.Receipt{{
			TxHash: txHash,
			Status: types.ReceiptStatusFailed,
			Logs: []*types.Log{{
				Address: token,
				Topics: []common.Hash{
					erc20TransferTopic,
					common.BytesToHash(from.Bytes()),
					common.BytesToHash(to.Bytes()),
				},
				Data:  common.LeftPadBytes(big.NewInt(1).Bytes(), 32),
				Index: 0,
			}},
		}}
		got := Block(chain, block, receipts, nil)
		if len(got.Transfers) != 0 {
			t.Fatalf("expected no transfers, got %+v", got.Transfers)
		}
	})
}

func assertTransfer(t *testing.T, got, want event.Transfer) {
	t.Helper()
	if got.Kind != want.Kind || got.TxID != want.TxID || got.From != want.From ||
		got.Asset != want.Asset || got.Amount != want.Amount {
		t.Fatalf("transfer mismatch\n got: %+v\nwant: %+v", got, want)
	}
	if (got.To == nil) != (want.To == nil) || (got.To != nil && want.To != nil && *got.To != *want.To) {
		t.Fatalf("to mismatch got=%v want=%v", got.To, want.To)
	}
	if (got.TokenID == nil) != (want.TokenID == nil) ||
		(got.TokenID != nil && want.TokenID != nil && *got.TokenID != *want.TokenID) {
		t.Fatalf("token_id mismatch got=%v want=%v", got.TokenID, want.TokenID)
	}
}

func findKind(transfers []event.Transfer, kind event.TransferKind) event.Transfer {
	found := findAllKind(transfers, kind)
	if len(found) == 0 {
		return event.Transfer{}
	}
	return found[0]
}

func findAllKind(transfers []event.Transfer, kind event.TransferKind) []event.Transfer {
	var out []event.Transfer
	for _, xfer := range transfers {
		if xfer.Kind == kind {
			out = append(out, xfer)
		}
	}
	return out
}

func erc1155BatchData(ids, values []uint64) []byte {
	const word = 32
	idBytes := word + word*len(ids)
	data := make([]byte, 0, word*2+idBytes+word+word*len(values))
	data = append(data, common.LeftPadBytes(big.NewInt(64).Bytes(), word)...)
	valuesOffset := 64 + idBytes
	data = append(data, common.LeftPadBytes(big.NewInt(int64(valuesOffset)).Bytes(), word)...)
	data = append(data, common.LeftPadBytes(big.NewInt(int64(len(ids))).Bytes(), word)...)
	for _, id := range ids {
		data = append(data, common.LeftPadBytes(big.NewInt(int64(id)).Bytes(), word)...)
	}
	data = append(data, common.LeftPadBytes(big.NewInt(int64(len(values))).Bytes(), word)...)
	for _, value := range values {
		data = append(data, common.LeftPadBytes(big.NewInt(int64(value)).Bytes(), word)...)
	}
	return data
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func ptr(value string) *string { return &value }

func addrHex(addr common.Address) string {
	return addr.Hex()
}
