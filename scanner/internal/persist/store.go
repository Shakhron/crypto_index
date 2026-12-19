// Package persist stores the scanner canonical window across restarts.
package persist

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ethereum/go-ethereum/common"

	"crypto_index/scanner/internal/canonical"
)

// State is the durable tip snapshot written after a successful ingest.
type State struct {
	Blocks    []canonical.BlockRef `json:"blocks"`
	Confirmed []common.Hash        `json:"confirmed"`
	Finalized []common.Hash        `json:"finalized"`
}

// FileStore reads and writes [State] as JSON on disk.
type FileStore struct {
	path string
}

// NewFileStore stores snapshots at path.
func NewFileStore(path string) *FileStore {
	return &FileStore{path: path}
}

// Load returns the last saved state. A missing file is an empty snapshot.
func (s *FileStore) Load() (State, error) {
	raw, err := os.ReadFile(filepath.Clean(s.path))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return State{}, nil
		}
		return State{}, fmt.Errorf("persist: read %s: %w", s.path, err)
	}
	var state State
	if err := json.Unmarshal(raw, &state); err != nil {
		return State{}, fmt.Errorf("persist: parse %s: %w", s.path, err)
	}
	return state, nil
}

// Save writes state atomically via a temporary file in the same directory.
func (s *FileStore) Save(state State) error {
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("persist: encode: %w", err)
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("persist: mkdir %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, "window-*.tmp")
	if err != nil {
		return fmt.Errorf("persist: temp: %w", err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("persist: write: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("persist: close: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("persist: rename: %w", err)
	}
	return nil
}
