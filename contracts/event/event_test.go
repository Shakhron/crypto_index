package event

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestEncodeDecode(t *testing.T) {
	producedAt := time.Date(2026, 3, 11, 12, 0, 0, 0, time.UTC)

	t.Run("should round-trip block_added with transfers and opaque family_data", func(t *testing.T) {
		to := "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		original := BlockAdded{
			Envelope: Envelope{
				V:          SchemaVersion,
				Type:       TypeBlockAdded,
				Chain:      "eip155:1",
				Family:     FamilyEVM,
				ProducedAt: producedAt,
			},
			Height:    21_000_000,
			ID:        "0xblock",
			ParentID:  "0xparent",
			Timestamp: 1_700_000_000,
			Transfers: []Transfer{{
				Kind:   TransferKindNative,
				TxID:   "0xtx",
				From:   "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				To:     &to,
				Asset:  AssetNative,
				Amount: "1000",
				FamilyData: mustRaw(t, map[string]any{
					"log_index": nil,
				}),
			}},
			Touched: []string{
				"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				to,
			},
			FamilyData: mustRaw(t, map[string]any{
				"transactions": []map[string]any{{
					"hash":   "0xtx",
					"index":  0,
					"status": 1,
				}},
			}),
		}

		raw, err := Encode(original)
		if err != nil {
			t.Fatal(err)
		}
		assertJSONType(t, raw, string(TypeBlockAdded))

		decoded, err := Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := decoded.(BlockAdded)
		if !ok {
			t.Fatalf("expected BlockAdded, got %T", decoded)
		}
		if got.Height != original.Height || got.ID != original.ID || got.ParentID != original.ParentID {
			t.Fatalf("block identity mismatch: %+v", got)
		}
		if len(got.Transfers) != 1 || got.Transfers[0].Amount != "1000" || got.Transfers[0].To == nil || *got.Transfers[0].To != to {
			t.Fatalf("transfers mismatch: %+v", got.Transfers)
		}
		if !bytes.Equal(got.FamilyData, original.FamilyData) {
			t.Fatalf("family_data mismatch: %s vs %s", got.FamilyData, original.FamilyData)
		}
	})

	t.Run("should round-trip light block lifecycle events", func(t *testing.T) {
		cases := []struct {
			name  string
			event any
			typ   Type
		}{
			{
				name: "reverted",
				typ:  TypeBlockReverted,
				event: BlockReverted{
					Envelope: Envelope{V: SchemaVersion, Type: TypeBlockReverted, Chain: "eip155:1", Family: FamilyEVM, ProducedAt: producedAt},
					Height:   10, ID: "0xdead",
				},
			},
			{
				name: "confirmed",
				typ:  TypeBlockConfirmed,
				event: BlockConfirmed{
					Envelope: Envelope{V: SchemaVersion, Type: TypeBlockConfirmed, Chain: "eip155:1", Family: FamilyEVM, ProducedAt: producedAt},
					Height:   10, ID: "0xdead",
				},
			},
			{
				name: "finalized",
				typ:  TypeBlockFinalized,
				event: BlockFinalized{
					Envelope: Envelope{V: SchemaVersion, Type: TypeBlockFinalized, Chain: "eip155:1", Family: FamilyEVM, ProducedAt: producedAt},
					Height:   10, ID: "0xdead",
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				raw, err := Encode(tc.event)
				if err != nil {
					t.Fatal(err)
				}
				assertJSONType(t, raw, string(tc.typ))
				decoded, err := Decode(raw)
				if err != nil {
					t.Fatal(err)
				}
				assertLightBlock(t, tc.typ, decoded)
			})
		}
	})

	t.Run("should round-trip mempool events including optional fields", func(t *testing.T) {
		to := "0xcccccccccccccccccccccccccccccccccccccccc"
		replacement := "0xnew"
		added := MempoolTxAdded{
			Envelope:    Envelope{V: SchemaVersion, Type: TypeMempoolTxAdded, Chain: "eip155:8453", Family: FamilyEVM, ProducedAt: producedAt},
			TxID:        "0xtx",
			From:        "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			To:          &to,
			Touched:     []string{"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", to},
			FirstSeenAt: producedAt,
		}
		raw, err := Encode(added)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		gotAdded := decoded.(MempoolTxAdded)
		if gotAdded.TxID != added.TxID || gotAdded.To == nil || *gotAdded.To != to {
			t.Fatalf("unexpected added %+v", gotAdded)
		}

		removed := MempoolTxRemoved{
			Envelope:        Envelope{V: SchemaVersion, Type: TypeMempoolTxRemoved, Chain: "eip155:8453", Family: FamilyEVM, ProducedAt: producedAt},
			TxID:            "0xtx",
			From:            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Touched:         []string{"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
			FirstSeenAt:     producedAt,
			Reason:          MempoolReasonReplaced,
			ReplacementTxID: &replacement,
		}
		raw, err = Encode(removed)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err = Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		gotRemoved := decoded.(MempoolTxRemoved)
		if gotRemoved.Reason != MempoolReasonReplaced || gotRemoved.ReplacementTxID == nil || *gotRemoved.ReplacementTxID != replacement {
			t.Fatalf("unexpected removed %+v", gotRemoved)
		}
	})

	t.Run("should round-trip subscription upsert and delete", func(t *testing.T) {
		upsert := Subscription{
			Envelope:  Envelope{V: SchemaVersion, Type: TypeSubscriptionUpsert, Chain: "eip155:1", Family: FamilyEVM, ProducedAt: producedAt},
			Address:   "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Op:        SubscriptionUpsert,
			UpdatedAt: producedAt,
		}
		raw, err := Encode(upsert)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		got := decoded.(Subscription)
		if got.Op != SubscriptionUpsert || got.Address != upsert.Address {
			t.Fatalf("unexpected %+v", got)
		}
	})

	t.Run("should reject encode when envelope type does not match value", func(t *testing.T) {
		_, err := Encode(BlockAdded{
			Envelope: Envelope{V: SchemaVersion, Type: TypeBlockReverted, Chain: "eip155:1", Family: FamilyEVM, ProducedAt: producedAt},
			Height:   1,
			ID:       "0x1",
			ParentID: "0x0",
		})
		if !errors.Is(err, ErrInvalidEvent) {
			t.Fatalf("expected ErrInvalidEvent, got %v", err)
		}
	})

	t.Run("should reject decode of unknown type and unsupported version", func(t *testing.T) {
		_, err := Decode([]byte(`{"v":1,"type":"nope","chain":"eip155:1","family":"evm","produced_at":"2026-03-11T12:00:00Z"}`))
		if !errors.Is(err, ErrUnknownType) {
			t.Fatalf("expected ErrUnknownType, got %v", err)
		}
		_, err = Decode([]byte(`{"v":99,"type":"block_added","chain":"eip155:1","family":"evm","produced_at":"2026-03-11T12:00:00Z","height":1,"id":"0x1","parent_id":"0x0","timestamp":0}`))
		if !errors.Is(err, ErrUnsupportedVersion) {
			t.Fatalf("expected ErrUnsupportedVersion, got %v", err)
		}
	})
}

func TestTopics(t *testing.T) {
	t.Run("should build block and mempool topic names from CAIP-2", func(t *testing.T) {
		if got := BlocksTopic("eip155:1"); got != "network.eip155-1.blocks" {
			t.Fatalf("blocks topic: %s", got)
		}
		if got := MempoolTopic("eip155:8453"); got != "network.eip155-8453.mempool" {
			t.Fatalf("mempool topic: %s", got)
		}
	})

	t.Run("should build subscription key", func(t *testing.T) {
		if got := SubscriptionKey("eip155:1", "0xAbC"); got != "eip155:1:0xabc" {
			t.Fatalf("subscription key: %s", got)
		}
	})
}

func assertLightBlock(t *testing.T, typ Type, decoded any) {
	t.Helper()
	if typ == TypeBlockReverted {
		got, ok := decoded.(BlockReverted)
		if !ok || got.ID != "0xdead" || got.Height != 10 {
			t.Fatalf("unexpected %+v", decoded)
		}
		return
	}
	if typ == TypeBlockConfirmed {
		got, ok := decoded.(BlockConfirmed)
		if !ok || got.ID != "0xdead" {
			t.Fatalf("unexpected %+v", decoded)
		}
		return
	}
	if typ == TypeBlockFinalized {
		got, ok := decoded.(BlockFinalized)
		if !ok || got.ID != "0xdead" {
			t.Fatalf("unexpected %+v", decoded)
		}
		return
	}
	t.Fatalf("unexpected light type %s", typ)
}

func mustRaw(t *testing.T, value any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func assertJSONType(t *testing.T, raw []byte, want string) {
	t.Helper()
	var probe struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		t.Fatal(err)
	}
	if probe.Type != want {
		t.Fatalf("type: got %q want %q", probe.Type, want)
	}
}
