// Package canonical tracks the canonical chain tip of an EVM network and
// detects reorganizations within a bounded window of recent blocks.
package canonical

import (
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/common"
)

// ErrNotContiguous is returned when a block does not extend the window tip.
var ErrNotContiguous = errors.New("canonical: block does not extend window tip")

// BlockRef identifies a block and links it to its parent.
type BlockRef struct {
	Number     uint64
	Hash       common.Hash
	ParentHash common.Hash
}

// Window is a contiguous, bounded sequence of the most recent canonical
// blocks, ordered from oldest to newest.
//
// Window is not safe for concurrent use.
type Window struct {
	capacity int
	blocks   []BlockRef
}

// NewWindow creates an empty window that keeps at most capacity blocks.
func NewWindow(capacity int) *Window {
	if capacity < 1 {
		panic("canonical: window capacity must be positive")
	}
	return &Window{capacity: capacity, blocks: make([]BlockRef, 0, capacity)}
}

// Len returns the number of blocks currently held by this window.
func (w *Window) Len() int {
	return len(w.blocks)
}

// Head returns the newest block, or false if the window is empty.
func (w *Window) Head() (BlockRef, bool) {
	if len(w.blocks) == 0 {
		return BlockRef{}, false
	}
	return w.blocks[len(w.blocks)-1], true
}

// Tail returns the oldest block, or false if the window is empty.
func (w *Window) Tail() (BlockRef, bool) {
	if len(w.blocks) == 0 {
		return BlockRef{}, false
	}
	return w.blocks[0], true
}

// Get returns the block at the given height, or false if the height is
// outside of this window.
func (w *Window) Get(number uint64) (BlockRef, bool) {
	tail, ok := w.Tail()
	if !ok || number < tail.Number {
		return BlockRef{}, false
	}
	index := number - tail.Number
	if index >= uint64(len(w.blocks)) {
		return BlockRef{}, false
	}
	return w.blocks[index], true
}

// Append adds a block on top of the tip, evicting the oldest block when the
// window is full.
//
// Returns [ErrNotContiguous] if the block is not a direct child of the tip.
func (w *Window) Append(ref BlockRef) error {
	if head, ok := w.Head(); ok {
		if ref.Number != head.Number+1 || ref.ParentHash != head.Hash {
			return fmt.Errorf("%w: tip %d %s, got %d with parent %s",
				ErrNotContiguous, head.Number, head.Hash, ref.Number, ref.ParentHash)
		}
	}
	if len(w.blocks) == w.capacity {
		w.blocks = w.blocks[1:]
	}
	w.blocks = append(w.blocks, ref)
	return nil
}

// Snapshot returns a copy of the blocks currently held by this window.
func (w *Window) Snapshot() []BlockRef {
	out := make([]BlockRef, len(w.blocks))
	copy(out, w.blocks)
	return out
}

// RestoreWindow rebuilds a window from a contiguous snapshot.
func RestoreWindow(capacity int, blocks []BlockRef) (*Window, error) {
	window := NewWindow(capacity)
	if len(blocks) > capacity {
		return nil, fmt.Errorf("canonical: snapshot length %d exceeds capacity %d", len(blocks), capacity)
	}
	for _, ref := range blocks {
		if err := window.Append(ref); err != nil {
			return nil, err
		}
	}
	return window, nil
}

// TruncateAfter removes every block above the given height and returns the
// removed blocks ordered from newest to oldest.
func (w *Window) TruncateAfter(number uint64) []BlockRef {
	var removed []BlockRef
	for head, ok := w.Head(); ok && head.Number > number; head, ok = w.Head() {
		removed = append(removed, head)
		w.blocks = w.blocks[:len(w.blocks)-1]
	}
	return removed
}
