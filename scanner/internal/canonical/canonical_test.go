package canonical

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

type fakeHeaderSource struct {
	headers map[common.Hash]BlockRef
	err     error
}

func (s *fakeHeaderSource) HeaderByHash(_ context.Context, hash common.Hash) (BlockRef, error) {
	if s.err != nil {
		return BlockRef{}, s.err
	}
	ref, ok := s.headers[hash]
	if !ok {
		return BlockRef{}, errors.New("not found")
	}
	return ref, nil
}

func (s *fakeHeaderSource) add(refs ...BlockRef) {
	for _, ref := range refs {
		s.headers[ref.Hash] = ref
	}
}

func newFakeHeaderSource() *fakeHeaderSource {
	return &fakeHeaderSource{headers: map[common.Hash]BlockRef{}}
}

func hashOf(fork byte, number uint64) common.Hash {
	var hash common.Hash
	hash[0] = fork + 1
	binary.BigEndian.PutUint64(hash[24:], number)
	return hash
}

// buildChain returns blocks [from, to] of the given fork, where the block at
// height from points to parent.
func buildChain(fork byte, from, to uint64, parent common.Hash) []BlockRef {
	refs := make([]BlockRef, 0, to-from+1)
	for number := from; number <= to; number++ {
		ref := BlockRef{Number: number, Hash: hashOf(fork, number), ParentHash: parent}
		refs = append(refs, ref)
		parent = ref.Hash
	}
	return refs
}

func numbers(refs []BlockRef) []uint64 {
	result := make([]uint64, len(refs))
	for i, ref := range refs {
		result[i] = ref.Number
	}
	return result
}

func equalNumbers(t *testing.T, name string, actual []BlockRef, expected ...uint64) {
	t.Helper()
	actualNumbers := numbers(actual)
	if len(actualNumbers) != len(expected) {
		t.Fatalf("%s: expected %v, got %v", name, expected, actualNumbers)
	}
	for i := range expected {
		if actualNumbers[i] != expected[i] {
			t.Fatalf("%s: expected %v, got %v", name, expected, actualNumbers)
		}
	}
}

func newFollowerWithChain(t *testing.T, capacity int, chain []BlockRef) (*Follower, *Window, *fakeHeaderSource) {
	t.Helper()
	window := NewWindow(capacity)
	source := newFakeHeaderSource()
	source.add(chain...)
	follower := NewFollower(window, source)
	for _, ref := range chain {
		if _, err := follower.Apply(t.Context(), ref); err != nil {
			t.Fatalf("seed block %d: %v", ref.Number, err)
		}
	}
	return follower, window, source
}

func TestWindow(t *testing.T) {
	t.Run("should evict oldest block when capacity is exceeded", func(t *testing.T) {
		window := NewWindow(3)
		for _, ref := range buildChain(0, 10, 14, common.Hash{}) {
			if err := window.Append(ref); err != nil {
				t.Fatal(err)
			}
		}
		tail, _ := window.Tail()
		head, _ := window.Head()
		if window.Len() != 3 || tail.Number != 12 || head.Number != 14 {
			t.Fatalf("expected blocks 12..14, got len=%d tail=%d head=%d", window.Len(), tail.Number, head.Number)
		}
		if _, ok := window.Get(11); ok {
			t.Fatal("expected evicted block 11 to be absent")
		}
	})

	t.Run("should reject block whose parent is not the tip", func(t *testing.T) {
		window := NewWindow(5)
		chain := buildChain(0, 1, 2, common.Hash{})
		_ = window.Append(chain[0])
		foreign := buildChain(1, 2, 2, common.Hash{})[0]
		if err := window.Append(foreign); !errors.Is(err, ErrNotContiguous) {
			t.Fatalf("expected ErrNotContiguous, got %v", err)
		}
	})

	t.Run("should restore a snapshot of contiguous blocks", func(t *testing.T) {
		window := NewWindow(5)
		chain := buildChain(0, 10, 13, common.Hash{})
		for _, ref := range chain {
			if err := window.Append(ref); err != nil {
				t.Fatal(err)
			}
		}
		restored, err := RestoreWindow(5, window.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		head, _ := restored.Head()
		tail, _ := restored.Tail()
		if restored.Len() != 4 || tail.Number != 10 || head.Number != 13 {
			t.Fatalf("restored len=%d tail=%d head=%d", restored.Len(), tail.Number, head.Number)
		}
	})

	t.Run("should reject a snapshot longer than capacity", func(t *testing.T) {
		_, err := RestoreWindow(2, buildChain(0, 1, 3, common.Hash{}))
		if err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("should return truncated blocks from newest to oldest", func(t *testing.T) {
		window := NewWindow(10)
		for _, ref := range buildChain(0, 1, 5, common.Hash{}) {
			_ = window.Append(ref)
		}
		removed := window.TruncateAfter(2)
		equalNumbers(t, "removed", removed, 5, 4, 3)
		head, _ := window.Head()
		if head.Number != 2 {
			t.Fatalf("expected head 2, got %d", head.Number)
		}
	})
}

func TestFollower(t *testing.T) {
	ctx := t.Context()

	t.Run("should add first block to empty window", func(t *testing.T) {
		follower, _, _ := newFollowerWithChain(t, 10, nil)
		block := buildChain(0, 100, 100, common.Hash{})[0]
		update, err := follower.Apply(ctx, block)
		if err != nil {
			t.Fatal(err)
		}
		equalNumbers(t, "added", update.Added, 100)
		equalNumbers(t, "reverted", update.Reverted)
	})

	t.Run("should extend chain when block parent is the tip", func(t *testing.T) {
		chain := buildChain(0, 1, 4, common.Hash{})
		follower, _, _ := newFollowerWithChain(t, 10, chain[:3])
		update, err := follower.Apply(ctx, chain[3])
		if err != nil {
			t.Fatal(err)
		}
		equalNumbers(t, "added", update.Added, 4)
		equalNumbers(t, "reverted", update.Reverted)
	})

	t.Run("should ignore already known block", func(t *testing.T) {
		chain := buildChain(0, 1, 4, common.Hash{})
		follower, _, _ := newFollowerWithChain(t, 10, chain)
		update, err := follower.Apply(ctx, chain[2])
		if err != nil {
			t.Fatal(err)
		}
		if !update.IsEmpty() {
			t.Fatalf("expected empty update, got %+v", update)
		}
	})

	t.Run("should return gap error when block skips heights", func(t *testing.T) {
		chain := buildChain(0, 1, 5, common.Hash{})
		follower, _, _ := newFollowerWithChain(t, 10, chain[:2])
		if _, err := follower.Apply(ctx, chain[4]); !errors.Is(err, ErrGap) {
			t.Fatalf("expected ErrGap, got %v", err)
		}
	})

	t.Run("should revert orphaned blocks and add new branch on reorg", func(t *testing.T) {
		chain := buildChain(0, 1, 5, common.Hash{})
		follower, window, source := newFollowerWithChain(t, 10, chain)
		fork := buildChain(1, 4, 6, chain[2].Hash)
		source.add(fork...)
		update, err := follower.Apply(ctx, fork[2])
		if err != nil {
			t.Fatal(err)
		}
		equalNumbers(t, "reverted", update.Reverted, 5, 4)
		equalNumbers(t, "added", update.Added, 4, 5, 6)
		head, _ := window.Head()
		if head.Hash != fork[2].Hash {
			t.Fatalf("expected head %s, got %s", fork[2].Hash, head.Hash)
		}
	})

	t.Run("should replace tip when competing block has the same height", func(t *testing.T) {
		chain := buildChain(0, 1, 5, common.Hash{})
		follower, _, _ := newFollowerWithChain(t, 10, chain)
		competing := buildChain(1, 5, 5, chain[3].Hash)[0]
		update, err := follower.Apply(ctx, competing)
		if err != nil {
			t.Fatal(err)
		}
		equalNumbers(t, "reverted", update.Reverted, 5)
		equalNumbers(t, "added", update.Added, 5)
	})

	t.Run("should fail and keep window unchanged when reorg is deeper than window", func(t *testing.T) {
		chain := buildChain(0, 1, 10, common.Hash{})
		follower, window, source := newFollowerWithChain(t, 3, chain)
		fork := buildChain(1, 5, 11, chain[3].Hash)
		source.add(fork...)
		_, err := follower.Apply(ctx, fork[len(fork)-1])
		if !errors.Is(err, ErrReorgTooDeep) {
			t.Fatalf("expected ErrReorgTooDeep, got %v", err)
		}
		head, _ := window.Head()
		if head.Hash != chain[9].Hash || window.Len() != 3 {
			t.Fatalf("expected window untouched, got head %d len %d", head.Number, window.Len())
		}
	})

	t.Run("should keep window unchanged when parent fetch fails", func(t *testing.T) {
		chain := buildChain(0, 1, 5, common.Hash{})
		follower, window, source := newFollowerWithChain(t, 10, chain)
		fork := buildChain(1, 4, 6, chain[2].Hash)
		source.err = errors.New("rpc unavailable")
		if _, err := follower.Apply(ctx, fork[2]); err == nil {
			t.Fatal("expected error")
		}
		head, _ := window.Head()
		if head.Hash != chain[4].Hash {
			t.Fatalf("expected head %s, got %s", chain[4].Hash, head.Hash)
		}
	})

	t.Run("should reject header that does not match requested parent", func(t *testing.T) {
		chain := buildChain(0, 1, 5, common.Hash{})
		follower, _, source := newFollowerWithChain(t, 10, chain)
		fork := buildChain(1, 4, 6, chain[2].Hash)
		source.add(fork...)
		source.headers[fork[1].Hash] = BlockRef{Number: 3, Hash: fork[1].Hash}
		if _, err := follower.Apply(ctx, fork[2]); !errors.Is(err, ErrInconsistentHeader) {
			t.Fatalf("expected ErrInconsistentHeader, got %v", err)
		}
	})
}
