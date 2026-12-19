// Package bus publishes scanner block and mempool events to Redpanda.
package bus

import (
	"context"
	"fmt"

	"crypto_index/contracts/event"
)

// Writer sends a single Kafka record.
type Writer interface {
	Write(ctx context.Context, topic string, key, value []byte) error
}

// Publisher encodes bus events and writes them to the chain topics.
type Publisher struct {
	chain  string
	writer Writer
}

// NewPublisher creates a publisher for the given CAIP-2 chain id.
func NewPublisher(chain string, writer Writer) *Publisher {
	if writer == nil {
		panic("bus: nil writer")
	}
	return &Publisher{chain: chain, writer: writer}
}

// Publish encodes value and writes it to the matching chain topic.
//
// Block events go to [event.BlocksTopic] keyed by chain. Mempool events go to
// [event.MempoolTopic] keyed by tx id so the block partition stays isolated.
func (p *Publisher) Publish(ctx context.Context, value any) error {
	raw, err := event.Encode(value)
	if err != nil {
		return fmt.Errorf("bus: encode: %w", err)
	}
	topic, key, err := p.route(value)
	if err != nil {
		return err
	}
	if err := p.writer.Write(ctx, topic, key, raw); err != nil {
		return fmt.Errorf("bus: write %s: %w", topic, err)
	}
	return nil
}

func (p *Publisher) route(value any) (string, []byte, error) {
	switch eventValue := value.(type) {
	case event.BlockAdded, event.BlockReverted, event.BlockConfirmed, event.BlockFinalized:
		return event.BlocksTopic(p.chain), []byte(p.chain), nil
	case event.MempoolTxAdded:
		return mempoolRoute(p.chain, eventValue.TxID)
	case event.MempoolTxUpdated:
		return mempoolRoute(p.chain, eventValue.TxID)
	case event.MempoolTxRemoved:
		return mempoolRoute(p.chain, eventValue.TxID)
	default:
		return "", nil, fmt.Errorf("bus: unsupported event %T", value)
	}
}

func mempoolRoute(chain, txID string) (string, []byte, error) {
	if txID == "" {
		return "", nil, fmt.Errorf("bus: empty mempool tx id")
	}
	return event.MempoolTopic(chain), []byte(txID), nil
}
