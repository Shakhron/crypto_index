package canonical

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/ethereum/go-ethereum/common"
)

var (
	// ErrGap is returned when a block skips heights above the window tip.
	// Callers must feed blocks sequentially.
	ErrGap = errors.New("canonical: block is not adjacent to window tip")

	// ErrReorgTooDeep is returned when the common ancestor of a competing
	// branch lies outside of the window.
	ErrReorgTooDeep = errors.New("canonical: reorg is deeper than window")

	// ErrInconsistentHeader is returned when the header source returns a block
	// that does not match the requested parent.
	ErrInconsistentHeader = errors.New("canonical: inconsistent header from source")
)

// HeaderSource fetches block headers from the network.
type HeaderSource interface {
	// HeaderByHash returns the header of the block with the given hash.
	HeaderByHash(ctx context.Context, hash common.Hash) (BlockRef, error)
}

// Update describes how the canonical chain changed after applying a block.
//
// Consumers must apply [Update.Reverted] before [Update.Added].
type Update struct {
	// Reverted holds orphaned blocks ordered from newest to oldest.
	Reverted []BlockRef
	// Added holds new canonical blocks ordered from oldest to newest.
	Added []BlockRef
}

// IsEmpty reports whether this update changes nothing.
func (u Update) IsEmpty() bool {
	return len(u.Reverted) == 0 && len(u.Added) == 0
}

// Follower keeps a [Window] in sync with the network's canonical chain and
// turns every observed block into an [Update].
//
// Follower is not safe for concurrent use.
type Follower struct {
	window *Window
	source HeaderSource
}

// NewFollower creates a follower that maintains window and fetches missing
// ancestors from source.
func NewFollower(window *Window, source HeaderSource) *Follower {
	return &Follower{window: window, source: source}
}

// Apply reconciles the window with a newly observed block.
//
// The block must be at most one height above the tip. When the block belongs
// to a competing branch, Apply walks back through its ancestors until it
// meets the window, reverts the orphaned blocks and adds the new branch.
// On error, the window is left unchanged.
func (f *Follower) Apply(ctx context.Context, block BlockRef) (Update, error) {
	tip, ok := f.window.Head()
	if !ok {
		return f.extend(nil, []BlockRef{block})
	}
	if block.Number > tip.Number+1 {
		return Update{}, fmt.Errorf("%w: block %d, tip %d", ErrGap, block.Number, tip.Number)
	}
	if known, ok := f.window.Get(block.Number); ok && known.Hash == block.Hash {
		return Update{}, nil
	}
	branch, ancestor, err := f.collectBranch(ctx, block)
	if err != nil {
		return Update{}, err
	}
	return f.extend(f.window.TruncateAfter(ancestor), branch)
}

func (f *Follower) extend(reverted, branch []BlockRef) (Update, error) {
	for _, ref := range branch {
		if err := f.window.Append(ref); err != nil {
			return Update{}, err
		}
	}
	return Update{Reverted: reverted, Added: branch}, nil
}

// collectBranch walks back from block until it finds a parent present in the
// window and returns the branch ordered from oldest to newest together with
// the height of the common ancestor.
func (f *Follower) collectBranch(ctx context.Context, block BlockRef) ([]BlockRef, uint64, error) {
	branch := []BlockRef{block}
	current := block
	for {
		if current.Number == 0 {
			return nil, 0, ErrReorgTooDeep
		}
		parent, ok := f.window.Get(current.Number - 1)
		if !ok {
			return nil, 0, fmt.Errorf("%w: no ancestor for block %d", ErrReorgTooDeep, block.Number)
		}
		if parent.Hash == current.ParentHash {
			slices.Reverse(branch)
			return branch, parent.Number, nil
		}
		next, err := f.source.HeaderByHash(ctx, current.ParentHash)
		if err != nil {
			return nil, 0, fmt.Errorf("canonical: fetch parent %s: %w", current.ParentHash, err)
		}
		if next.Hash != current.ParentHash || next.Number != current.Number-1 {
			return nil, 0, fmt.Errorf("%w: requested %d %s, got %d %s", ErrInconsistentHeader,
				current.Number-1, current.ParentHash, next.Number, next.Hash)
		}
		branch = append(branch, next)
		current = next
	}
}
