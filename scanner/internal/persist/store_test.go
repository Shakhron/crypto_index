package persist

import (
	"path/filepath"
	"testing"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/scanner/internal/canonical"
)

func TestFileStore(t *testing.T) {
	t.Run("should round-trip window and confirmation hashes", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "window.json")
		store := NewFileStore(path)
		state := State{
			Blocks: []canonical.BlockRef{{
				Number:     10,
				Hash:       common.HexToHash("0x11"),
				ParentHash: common.HexToHash("0x10"),
			}},
			Confirmed: []common.Hash{common.HexToHash("0x11")},
			Finalized: []common.Hash{common.HexToHash("0x10")},
		}
		if err := store.Save(state); err != nil {
			t.Fatal(err)
		}
		got, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Blocks) != 1 || got.Blocks[0].Number != 10 {
			t.Fatalf("blocks %+v", got.Blocks)
		}
		if len(got.Confirmed) != 1 || got.Confirmed[0] != state.Confirmed[0] {
			t.Fatalf("confirmed %+v", got.Confirmed)
		}
		if len(got.Finalized) != 1 || got.Finalized[0] != state.Finalized[0] {
			t.Fatalf("finalized %+v", got.Finalized)
		}
	})

	t.Run("should return empty state when file is missing", func(t *testing.T) {
		store := NewFileStore(filepath.Join(t.TempDir(), "missing.json"))
		got, err := store.Load()
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Blocks) != 0 {
			t.Fatalf("expected empty, got %+v", got)
		}
	})
}
