// Package chain describes per-network settings of supported EVM chains.
package chain

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"
)

// FinalityStrategy defines how a chain decides that a block can no longer
// be reorganized.
type FinalityStrategy string

const (
	// FinalityTag relies on the node's "finalized" block tag.
	FinalityTag FinalityStrategy = "tag"
	// FinalityDepth treats a block as final after a fixed number of blocks.
	FinalityDepth FinalityStrategy = "depth"
)

// TraceMethod is the RPC method used to fetch internal calls of a block.
type TraceMethod string

const (
	// TraceDebug uses debug_traceBlockByHash with the callTracer.
	TraceDebug TraceMethod = "debug_traceBlockByHash"
	// TraceParity uses the Parity-style trace_block.
	TraceParity TraceMethod = "trace_block"
)

// Config holds the settings of a single EVM chain.
type Config struct {
	Name      string        `yaml:"name"`
	ChainID   uint64        `yaml:"chain_id"`
	BlockTime time.Duration `yaml:"block_time"`
	// Window is the number of recent blocks kept for reorg detection and
	// confirmation tracking.
	Window int `yaml:"window"`
	// Confirmations is the number of blocks on top of a block after which
	// its transactions are shown as confirmed.
	Confirmations uint64     `yaml:"confirmations"`
	Finality      Finality   `yaml:"finality"`
	Traces        Traces     `yaml:"traces"`
	Endpoints     []Endpoint `yaml:"endpoints"`
}

// Finality configures how block finality is determined.
type Finality struct {
	Strategy FinalityStrategy `yaml:"strategy"`
	// Depth is required when Strategy is [FinalityDepth].
	Depth uint64 `yaml:"depth"`
}

// Traces configures fetching of internal calls.
type Traces struct {
	Method TraceMethod `yaml:"method"`
}

// Endpoint is a JSON-RPC node used to read chain data.
type Endpoint struct {
	Name string `yaml:"name"`
	HTTP string `yaml:"http"`
	WS   string `yaml:"ws"`
	// MaxRPS limits requests per second sent to this endpoint.
	MaxRPS int `yaml:"max_rps"`
	// SupportsTraces marks endpoints that serve the configured trace method.
	SupportsTraces bool `yaml:"supports_traces"`
}

// Load reads a chain config from path, expanding ${ENV} references so that
// provider keys stay out of the repository.
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return Config{}, fmt.Errorf("chain: read %s: %w", path, err)
	}
	var config Config
	if err := yaml.Unmarshal([]byte(os.ExpandEnv(string(raw))), &config); err != nil {
		return Config{}, fmt.Errorf("chain: parse %s: %w", path, err)
	}
	if err := config.Validate(); err != nil {
		return Config{}, fmt.Errorf("chain: %s: %w", path, err)
	}
	return config, nil
}

// LoadDir loads every *.yaml chain config in dir.
func LoadDir(dir string) ([]Config, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, fmt.Errorf("chain: list %s: %w", dir, err)
	}
	configs := make([]Config, 0, len(paths))
	for _, path := range paths {
		config, err := Load(path)
		if err != nil {
			return nil, err
		}
		configs = append(configs, config)
	}
	return configs, nil
}

// Validate reports every inconsistency in this config.
func (c Config) Validate() error {
	var errs []error
	if c.Name == "" {
		errs = append(errs, errors.New("name is required"))
	}
	if c.ChainID == 0 {
		errs = append(errs, errors.New("chain_id is required"))
	}
	if c.BlockTime <= 0 {
		errs = append(errs, errors.New("block_time must be positive"))
	}
	if c.Window < 1 {
		errs = append(errs, errors.New("window must be positive"))
	}
	if c.Confirmations >= uint64(max(c.Window, 0)) {
		errs = append(errs, errors.New("confirmations must be smaller than window"))
	}
	errs = append(errs, c.Finality.validate(c.Window)...)
	errs = append(errs, c.validateEndpoints()...)
	return errors.Join(errs...)
}

func (f Finality) validate(window int) []error {
	switch f.Strategy {
	case FinalityTag:
		return nil
	case FinalityDepth:
		if f.Depth == 0 || f.Depth > uint64(max(window, 0)) {
			return []error{errors.New("finality.depth must be in (0, window]")}
		}
		return nil
	default:
		return []error{fmt.Errorf("unknown finality.strategy %q", f.Strategy)}
	}
}

func (c Config) validateEndpoints() []error {
	if len(c.Endpoints) == 0 {
		return []error{errors.New("at least one endpoint is required")}
	}
	var errs []error
	hasTraces := false
	for i, endpoint := range c.Endpoints {
		if endpoint.HTTP == "" {
			errs = append(errs, fmt.Errorf("endpoints[%d].http is required", i))
		}
		hasTraces = hasTraces || endpoint.SupportsTraces
	}
	switch c.Traces.Method {
	case TraceDebug, TraceParity:
	default:
		errs = append(errs, fmt.Errorf("unknown traces.method %q", c.Traces.Method))
	}
	if !hasTraces {
		errs = append(errs, errors.New("at least one endpoint must support traces"))
	}
	return errs
}
