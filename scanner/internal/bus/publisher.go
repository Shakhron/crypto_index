// Package bus publishes scanner events to Redpanda.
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

// Publisher encodes bus events and writes them to the chain block topic.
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

// Publish encodes value and writes it to [event.BlocksTopic] with the chain as key.
func (p *Publisher) Publish(ctx context.Context, value any) error {
	raw, err := event.Encode(value)
	if err != nil {
		return fmt.Errorf("bus: encode: %w", err)
	}
	topic := event.BlocksTopic(p.chain)
	if err := p.writer.Write(ctx, topic, []byte(p.chain), raw); err != nil {
		return fmt.Errorf("bus: write %s: %w", topic, err)
	}
	return nil
}
