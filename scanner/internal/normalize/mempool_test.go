package normalize

import (
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/contracts/event"
	"crypto_index/scanner/internal/evm"
)

func TestMempoolTx(t *testing.T) {
	const chain = "eip155:1"
	txHash := common.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222")
	from := common.HexToAddress("0x0000000000000000000000000000000000000001")
	to := common.HexToAddress("0x0000000000000000000000000000000000000002")
	token := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	seenAt := time.Date(2026, 3, 11, 12, 0, 0, 0, time.UTC)

	t.Run("should map native pending transfer and fee family_data", func(t *testing.T) {
		tx := &evm.PendingTx{
			Hash:     txHash,
			From:     from,
			To:       &to,
			Value:    big.NewInt(1_000),
			Nonce:    7,
			Gas:      21_000,
			GasPrice: big.NewInt(2),
			Type:     0,
		}

		got := MempoolAdded(chain, tx, seenAt)

		if got.Type != event.TypeMempoolTxAdded || got.TxID != txHash.Hex() || got.From != from.Hex() {
			t.Fatalf("identity %+v", got)
		}
		if got.To == nil || *got.To != to.Hex() {
			t.Fatalf("to %+v", got.To)
		}
		if !got.FirstSeenAt.Equal(seenAt) {
			t.Fatalf("first_seen_at %s", got.FirstSeenAt)
		}
		if len(got.Transfers) != 1 || got.Transfers[0].Kind != event.TransferKindNative || got.Transfers[0].Amount != "1000" {
			t.Fatalf("transfers %+v", got.Transfers)
		}
		if !contains(got.Touched, from.Hex()) || !contains(got.Touched, to.Hex()) {
			t.Fatalf("touched %v", got.Touched)
		}
		if len(got.FamilyData) == 0 {
			t.Fatal("missing family_data")
		}
	})

	t.Run("should decode ERC-20 transfer calldata into token transfer and touched", func(t *testing.T) {
		input := erc20TransferCalldata(to, big.NewInt(50))
		tx := &evm.PendingTx{
			Hash:  txHash,
			From:  from,
			To:    &token,
			Value: big.NewInt(0),
			Input: input,
		}

		got := MempoolAdded(chain, tx, seenAt)

		if len(got.Transfers) != 1 || got.Transfers[0].Kind != event.TransferKindToken {
			t.Fatalf("transfers %+v", got.Transfers)
		}
		if got.Transfers[0].To == nil || *got.Transfers[0].To != to.Hex() || got.Transfers[0].Amount != "50" {
			t.Fatalf("token xfer %+v", got.Transfers[0])
		}
		if got.Transfers[0].Asset != token.Hex() {
			t.Fatalf("asset %s", got.Transfers[0].Asset)
		}
		for _, want := range []string{from.Hex(), token.Hex(), to.Hex()} {
			if !contains(got.Touched, want) {
				t.Fatalf("touched missing %s: %v", want, got.Touched)
			}
		}
	})

	t.Run("should allow contract creation without to", func(t *testing.T) {
		tx := &evm.PendingTx{
			Hash:  txHash,
			From:  from,
			Value: big.NewInt(0),
		}

		got := MempoolAdded(chain, tx, seenAt)

		if got.To != nil {
			t.Fatalf("expected nil to, got %v", got.To)
		}
		if len(got.Transfers) != 0 {
			t.Fatalf("transfers %+v", got.Transfers)
		}
		if !contains(got.Touched, from.Hex()) {
			t.Fatalf("touched %v", got.Touched)
		}
	})
}

func erc20TransferCalldata(to common.Address, amount *big.Int) []byte {
	data := make([]byte, 4+32+32)
	copy(data[:4], []byte{0xa9, 0x05, 0x9c, 0xbb})
	copy(data[4+12:4+32], to.Bytes())
	copy(data[4+32:], common.LeftPadBytes(amount.Bytes(), 32))
	return data
}
