package bus

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"crypto_index/contracts/event"
)

type fakeWriter struct {
	topic string
	key   []byte
	value []byte
	err   error
}

func (w *fakeWriter) Write(_ context.Context, topic string, key, value []byte) error {
	if w.err != nil {
		return w.err
	}
	w.topic = topic
	w.key = append([]byte(nil), key...)
	w.value = append([]byte(nil), value...)
	return nil
}

func TestPublisher(t *testing.T) {
	t.Run("should encode block event onto BlocksTopic with chain key", func(t *testing.T) {
		writer := &fakeWriter{}
		publisher := NewPublisher("eip155:1", writer)
		msg := event.BlockAdded{
			Envelope: event.Envelope{
				V:          event.SchemaVersion,
				Type:       event.TypeBlockAdded,
				Chain:      "eip155:1",
				Family:     event.FamilyEVM,
				ProducedAt: time.Unix(1_700_000_000, 0).UTC(),
			},
			Height:   100,
			ID:       "0xabc",
			ParentID: "0xdef",
		}

		if err := publisher.Publish(t.Context(), msg); err != nil {
			t.Fatal(err)
		}
		if writer.topic != event.BlocksTopic("eip155:1") {
			t.Fatalf("topic %q", writer.topic)
		}
		if string(writer.key) != "eip155:1" {
			t.Fatalf("key %q", writer.key)
		}
		decoded, err := event.Decode(writer.value)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := decoded.(event.BlockAdded)
		if !ok || got.ID != "0xabc" || got.Height != 100 {
			t.Fatalf("decoded %+v", decoded)
		}
	})

	t.Run("should publish block_reverted the same way", func(t *testing.T) {
		writer := &fakeWriter{}
		publisher := NewPublisher("eip155:1", writer)
		msg := event.BlockReverted{
			Envelope: event.Envelope{
				V:          event.SchemaVersion,
				Type:       event.TypeBlockReverted,
				Chain:      "eip155:1",
				Family:     event.FamilyEVM,
				ProducedAt: time.Unix(1, 0).UTC(),
			},
			Height: 99,
			ID:     "0xold",
		}
		if err := publisher.Publish(t.Context(), msg); err != nil {
			t.Fatal(err)
		}
		var probe struct {
			Type event.Type `json:"type"`
			ID   string     `json:"id"`
		}
		if err := json.Unmarshal(writer.value, &probe); err != nil {
			t.Fatal(err)
		}
		if probe.Type != event.TypeBlockReverted || probe.ID != "0xold" {
			t.Fatalf("probe %+v", probe)
		}
	})

	t.Run("should encode mempool event onto MempoolTopic with tx_id key", func(t *testing.T) {
		writer := &fakeWriter{}
		publisher := NewPublisher("eip155:1", writer)
		msg := event.MempoolTxAdded{
			Envelope: event.Envelope{
				V:          event.SchemaVersion,
				Type:       event.TypeMempoolTxAdded,
				Chain:      "eip155:1",
				Family:     event.FamilyEVM,
				ProducedAt: time.Unix(1_700_000_000, 0).UTC(),
			},
			TxID:        "0xabc",
			From:        "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Touched:     []string{"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
			FirstSeenAt: time.Unix(1_700_000_000, 0).UTC(),
		}

		if err := publisher.Publish(t.Context(), msg); err != nil {
			t.Fatal(err)
		}
		if writer.topic != event.MempoolTopic("eip155:1") {
			t.Fatalf("topic %q", writer.topic)
		}
		if string(writer.key) != "0xabc" {
			t.Fatalf("key %q", writer.key)
		}
		decoded, err := event.Decode(writer.value)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := decoded.(event.MempoolTxAdded)
		if !ok || got.TxID != "0xabc" {
			t.Fatalf("decoded %+v", decoded)
		}
	})

	t.Run("should reject invalid event before write", func(t *testing.T) {
		writer := &fakeWriter{}
		publisher := NewPublisher("eip155:1", writer)
		err := publisher.Publish(t.Context(), event.BlockAdded{})
		if err == nil {
			t.Fatal("expected error")
		}
		if writer.value != nil {
			t.Fatal("write should not happen on encode failure")
		}
	})
}
