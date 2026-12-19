package bus

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// FranzWriter writes records through a franz-go client.
type FranzWriter struct {
	client *kgo.Client
}

// NewFranzWriter wraps client as a [Writer].
func NewFranzWriter(client *kgo.Client) *FranzWriter {
	if client == nil {
		panic("bus: nil kafka client")
	}
	return &FranzWriter{client: client}
}

// Write produces one record synchronously.
func (w *FranzWriter) Write(ctx context.Context, topic string, key, value []byte) error {
	record := &kgo.Record{
		Topic: topic,
		Key:   key,
		Value: value,
	}
	results := w.client.ProduceSync(ctx, record)
	if err := results.FirstErr(); err != nil {
		return fmt.Errorf("franz: produce: %w", err)
	}
	return nil
}

// Dial opens a franz-go producer for the given brokers.
func Dial(brokers []string) (*kgo.Client, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("bus: empty brokers")
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
	if err != nil {
		return nil, fmt.Errorf("bus: dial: %w", err)
	}
	return client, nil
}
