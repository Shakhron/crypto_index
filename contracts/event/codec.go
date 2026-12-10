package event

import (
	"encoding/json"
	"errors"
	"fmt"
)

var (
	// ErrInvalidEvent is returned when an event fails validation before encode.
	ErrInvalidEvent = errors.New("event: invalid event")
	// ErrUnknownType is returned when Decode sees an unknown type.
	ErrUnknownType = errors.New("event: unknown type")
	// ErrUnsupportedVersion is returned when Decode sees an unsupported v.
	ErrUnsupportedVersion = errors.New("event: unsupported version")
)

type envelopeProbe struct {
	V    uint `json:"v"`
	Type Type `json:"type"`
}

// Encode marshals a known event to JSON after validating its envelope.
func Encode(value any) ([]byte, error) {
	typ, env, err := inspect(value)
	if err != nil {
		return nil, err
	}
	if err := validateEnvelope(env, typ); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("event: encode: %w", err)
	}
	return raw, nil
}

// Decode unmarshals JSON into a concrete event value.
func Decode(raw []byte) (any, error) {
	var probe envelopeProbe
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, fmt.Errorf("event: decode envelope: %w", err)
	}
	if probe.V != SchemaVersion {
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedVersion, probe.V)
	}
	switch probe.Type {
	case TypeBlockAdded:
		return decodeAs[BlockAdded](raw)
	case TypeBlockReverted:
		return decodeAs[BlockReverted](raw)
	case TypeBlockConfirmed:
		return decodeAs[BlockConfirmed](raw)
	case TypeBlockFinalized:
		return decodeAs[BlockFinalized](raw)
	case TypeMempoolTxAdded:
		return decodeAs[MempoolTxAdded](raw)
	case TypeMempoolTxUpdated:
		return decodeAs[MempoolTxUpdated](raw)
	case TypeMempoolTxRemoved:
		return decodeAs[MempoolTxRemoved](raw)
	case TypeSubscriptionUpsert, TypeSubscriptionDelete:
		return decodeAs[Subscription](raw)
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnknownType, probe.Type)
	}
}

func decodeAs[T any](raw []byte) (T, error) {
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		return value, fmt.Errorf("event: decode: %w", err)
	}
	return value, nil
}

func inspect(value any) (Type, Envelope, error) {
	switch event := value.(type) {
	case BlockAdded:
		return TypeBlockAdded, event.Envelope, nil
	case BlockReverted:
		return TypeBlockReverted, event.Envelope, nil
	case BlockConfirmed:
		return TypeBlockConfirmed, event.Envelope, nil
	case BlockFinalized:
		return TypeBlockFinalized, event.Envelope, nil
	case MempoolTxAdded:
		return TypeMempoolTxAdded, event.Envelope, nil
	case MempoolTxUpdated:
		return TypeMempoolTxUpdated, event.Envelope, nil
	case MempoolTxRemoved:
		return TypeMempoolTxRemoved, event.Envelope, nil
	case Subscription:
		if event.Type != TypeSubscriptionUpsert && event.Type != TypeSubscriptionDelete {
			return "", Envelope{}, fmt.Errorf("%w: subscription type %q", ErrInvalidEvent, event.Type)
		}
		return event.Type, event.Envelope, nil
	default:
		return "", Envelope{}, fmt.Errorf("%w: unsupported Go type %T", ErrInvalidEvent, value)
	}
}

func validateEnvelope(env Envelope, expected Type) error {
	if env.V != SchemaVersion {
		return fmt.Errorf("%w: version %d", ErrInvalidEvent, env.V)
	}
	if env.Type != expected {
		return fmt.Errorf("%w: type %q does not match %q", ErrInvalidEvent, env.Type, expected)
	}
	if env.Chain == "" {
		return fmt.Errorf("%w: empty chain", ErrInvalidEvent)
	}
	if env.Family == "" {
		return fmt.Errorf("%w: empty family", ErrInvalidEvent)
	}
	if env.ProducedAt.IsZero() {
		return fmt.Errorf("%w: empty produced_at", ErrInvalidEvent)
	}
	return nil
}
