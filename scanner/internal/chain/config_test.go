package chain

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const validConfigYAML = `
name: ethereum
chain_id: 1
block_time: 12s
window: 96
confirmations: 12
finality:
  strategy: tag
traces:
  method: debug_traceBlockByHash
endpoints:
  - name: alchemy
    http: https://eth-mainnet.g.alchemy.com/v2/${TEST_PROVIDER_KEY}
    max_rps: 100
    supports_traces: true
`

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "chain.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestConfig(t *testing.T) {
	t.Run("should load config and expand environment variables", func(t *testing.T) {
		t.Setenv("TEST_PROVIDER_KEY", "secret")
		config, err := Load(writeConfig(t, validConfigYAML))
		if err != nil {
			t.Fatal(err)
		}
		if config.BlockTime != 12*time.Second {
			t.Fatalf("expected block_time 12s, got %s", config.BlockTime)
		}
		if !strings.HasSuffix(config.Endpoints[0].HTTP, "/secret") {
			t.Fatalf("expected expanded key, got %s", config.Endpoints[0].HTTP)
		}
	})

	t.Run("should reject confirmations not smaller than window", func(t *testing.T) {
		content := strings.Replace(validConfigYAML, "confirmations: 12", "confirmations: 96", 1)
		_, err := Load(writeConfig(t, content))
		if err == nil || !strings.Contains(err.Error(), "confirmations") {
			t.Fatalf("expected confirmations error, got %v", err)
		}
	})

	t.Run("should require depth for depth finality strategy", func(t *testing.T) {
		content := strings.Replace(validConfigYAML, "strategy: tag", "strategy: depth", 1)
		_, err := Load(writeConfig(t, content))
		if err == nil || !strings.Contains(err.Error(), "finality.depth") {
			t.Fatalf("expected finality.depth error, got %v", err)
		}
	})

	t.Run("should require an endpoint that supports traces", func(t *testing.T) {
		content := strings.Replace(validConfigYAML, "supports_traces: true", "supports_traces: false", 1)
		_, err := Load(writeConfig(t, content))
		if err == nil || !strings.Contains(err.Error(), "support traces") {
			t.Fatalf("expected traces error, got %v", err)
		}
	})

	t.Run("should load every bundled chain config", func(t *testing.T) {
		configs, err := LoadDir(filepath.Join("..", "..", "..", "configs", "chains"))
		if err != nil {
			t.Fatal(err)
		}
		if len(configs) == 0 {
			t.Fatal("expected bundled chain configs")
		}
	})
}
