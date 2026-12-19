package servicecfg

import (
	"testing"
)

func TestFromEnv(t *testing.T) {
	t.Run("should load required env and optional start height", func(t *testing.T) {
		t.Setenv("CHAIN_CONFIG", "configs/chains/ethereum.yaml")
		t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092,127.0.0.1:9093")
		t.Setenv("START_HEIGHT", "100")

		cfg, err := FromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.ChainConfigPath != "configs/chains/ethereum.yaml" {
			t.Fatalf("path %q", cfg.ChainConfigPath)
		}
		if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[0] != "127.0.0.1:9092" {
			t.Fatalf("brokers %#v", cfg.KafkaBrokers)
		}
		if cfg.StartHeight != 100 {
			t.Fatalf("start %d", cfg.StartHeight)
		}
		if cfg.WindowPath != "var/scanner-window.json" || cfg.MetricsAddr != ":9090" {
			t.Fatalf("defaults window=%q metrics=%q", cfg.WindowPath, cfg.MetricsAddr)
		}
		if cfg.LogLevel != "info" {
			t.Fatalf("log level %q", cfg.LogLevel)
		}
	})

	t.Run("should load optional window path and metrics addr", func(t *testing.T) {
		t.Setenv("CHAIN_CONFIG", "configs/chains/ethereum.yaml")
		t.Setenv("KAFKA_BROKERS", "127.0.0.1:19092")
		t.Setenv("WINDOW_PATH", "/tmp/window.json")
		t.Setenv("METRICS_ADDR", "127.0.0.1:9100")

		cfg, err := FromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.WindowPath != "/tmp/window.json" || cfg.MetricsAddr != "127.0.0.1:9100" {
			t.Fatalf("cfg %+v", cfg)
		}
	})

	t.Run("should load optional log level", func(t *testing.T) {
		t.Setenv("CHAIN_CONFIG", "configs/chains/ethereum.yaml")
		t.Setenv("KAFKA_BROKERS", "127.0.0.1:19092")
		t.Setenv("LOG_LEVEL", "debug")

		cfg, err := FromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.LogLevel != "debug" {
			t.Fatalf("log level %q", cfg.LogLevel)
		}
	})

	t.Run("should allow empty start height", func(t *testing.T) {
		t.Setenv("CHAIN_CONFIG", "configs/chains/base.yaml")
		t.Setenv("KAFKA_BROKERS", "localhost:9092")
		t.Setenv("START_HEIGHT", "")

		cfg, err := FromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.StartHeight != 0 {
			t.Fatalf("start %d", cfg.StartHeight)
		}
	})

	t.Run("should require CHAIN_CONFIG and KAFKA_BROKERS", func(t *testing.T) {
		t.Setenv("CHAIN_CONFIG", "")
		t.Setenv("KAFKA_BROKERS", "localhost:9092")
		if _, err := FromEnv(); err == nil {
			t.Fatal("expected error for missing CHAIN_CONFIG")
		}
		t.Setenv("CHAIN_CONFIG", "x.yaml")
		t.Setenv("KAFKA_BROKERS", "")
		if _, err := FromEnv(); err == nil {
			t.Fatal("expected error for missing KAFKA_BROKERS")
		}
	})
}
