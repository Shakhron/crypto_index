// Package servicecfg loads non-chain scanner settings from the environment.
package servicecfg

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Config holds process-level scanner settings (env only).
type Config struct {
	// ChainConfigPath is the path to a configs/chains/*.yaml file.
	ChainConfigPath string
	// KafkaBrokers is the Redpanda/Kafka seed broker list.
	KafkaBrokers []string
	// StartHeight is the first block to process; zero means current tip only.
	StartHeight uint64
	// WindowPath is the JSON snapshot path for the canonical window.
	WindowPath string
	// MetricsAddr is the Prometheus listen address.
	MetricsAddr string
	// LogLevel is the slog level name: debug, info, warn, or error.
	LogLevel string
}

// FromEnv reads CHAIN_CONFIG, KAFKA_BROKERS and optional START_HEIGHT.
func FromEnv() (Config, error) {
	path := strings.TrimSpace(os.Getenv("CHAIN_CONFIG"))
	if path == "" {
		return Config{}, fmt.Errorf("servicecfg: CHAIN_CONFIG is required")
	}
	brokersRaw := strings.TrimSpace(os.Getenv("KAFKA_BROKERS"))
	if brokersRaw == "" {
		return Config{}, fmt.Errorf("servicecfg: KAFKA_BROKERS is required")
	}
	brokers := splitComma(brokersRaw)
	if len(brokers) == 0 {
		return Config{}, fmt.Errorf("servicecfg: KAFKA_BROKERS is empty")
	}
	var startHeight uint64
	if raw := strings.TrimSpace(os.Getenv("START_HEIGHT")); raw != "" {
		value, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return Config{}, fmt.Errorf("servicecfg: START_HEIGHT: %w", err)
		}
		startHeight = value
	}
	windowPath := strings.TrimSpace(os.Getenv("WINDOW_PATH"))
	if windowPath == "" {
		windowPath = "var/scanner-window.json"
	}
	metricsAddr := strings.TrimSpace(os.Getenv("METRICS_ADDR"))
	if metricsAddr == "" {
		metricsAddr = ":9090"
	}
	logLevel := strings.ToLower(strings.TrimSpace(os.Getenv("LOG_LEVEL")))
	if logLevel == "" {
		logLevel = "info"
	}
	switch logLevel {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, fmt.Errorf("servicecfg: LOG_LEVEL must be debug, info, warn, or error")
	}
	return Config{
		ChainConfigPath: path,
		KafkaBrokers:    brokers,
		StartHeight:     startHeight,
		WindowPath:      windowPath,
		MetricsAddr:     metricsAddr,
		LogLevel:        logLevel,
	}, nil
}

func splitComma(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
