// Package event defines the JSON bus contracts shared by all services.
package event

import (
	"encoding/json"
	"time"
)

// SchemaVersion is the envelope version supported by this package.
const SchemaVersion uint = 1

// AssetNative marks a network's native currency in Transfer.Asset.
const AssetNative = "native"

// Type is the envelope event type.
type Type string

const (
	// TypeBlockAdded is published when a block becomes canonical tip.
	TypeBlockAdded Type = "block_added"
	// TypeBlockReverted is published when a previously added block is orphaned.
	TypeBlockReverted Type = "block_reverted"
	// TypeBlockConfirmed is published when a block reaches confirmations.
	TypeBlockConfirmed Type = "block_confirmed"
	// TypeBlockFinalized is published when a block is final for the network.
	TypeBlockFinalized Type = "block_finalized"
	// TypeMempoolTxAdded is published on first mempool observation.
	TypeMempoolTxAdded Type = "mempool_tx_added"
	// TypeMempoolTxUpdated is published when the same tx id changes in mempool.
	TypeMempoolTxUpdated Type = "mempool_tx_updated"
	// TypeMempoolTxRemoved is published when a mempool tx leaves the pool.
	TypeMempoolTxRemoved Type = "mempool_tx_removed"
	// TypeSubscriptionUpsert upserts a wallet subscription.
	TypeSubscriptionUpsert Type = "subscription_upsert"
	// TypeSubscriptionDelete deletes a wallet subscription.
	TypeSubscriptionDelete Type = "subscription_delete"
)

// Family identifies the chain family that produced the event.
type Family string

const (
	// FamilyEVM is the first supported family.
	FamilyEVM Family = "evm"
)

// TransferKind classifies a normalized value move.
type TransferKind string

const (
	// TransferKindNative is a native currency transfer.
	TransferKindNative TransferKind = "native"
	// TransferKindToken is a fungible token transfer.
	TransferKindToken TransferKind = "token"
	// TransferKindNFT is a non-fungible or multi-token transfer.
	TransferKindNFT TransferKind = "nft"
	// TransferKindInternal is an internal value move derived from traces.
	TransferKindInternal TransferKind = "internal"
	// TransferKindWithdrawal is a consensus withdrawal credit.
	TransferKindWithdrawal TransferKind = "withdrawal"
)

// MempoolReason explains why a mempool transaction was removed.
type MempoolReason string

const (
	// MempoolReasonIncluded means the tx was included in a block.
	MempoolReasonIncluded MempoolReason = "included"
	// MempoolReasonReplaced means the tx was replaced (e.g. RBF).
	MempoolReasonReplaced MempoolReason = "replaced"
	// MempoolReasonDropped means the tx was ejected without inclusion.
	MempoolReasonDropped MempoolReason = "dropped"
	// MempoolReasonExpired means the tx expired from the pool.
	MempoolReasonExpired MempoolReason = "expired"
)

// SubscriptionOp is the compacted-subscriptions mutation.
type SubscriptionOp string

const (
	// SubscriptionUpsert creates or updates a subscription.
	SubscriptionUpsert SubscriptionOp = "upsert"
	// SubscriptionDelete removes a subscription.
	SubscriptionDelete SubscriptionOp = "delete"
)

// Envelope is present on every bus message.
type Envelope struct {
	V          uint      `json:"v"`
	Type       Type      `json:"type"`
	Chain      string    `json:"chain"`
	Family     Family    `json:"family"`
	ProducedAt time.Time `json:"produced_at"`
}

// Transfer is a family-agnostic value movement.
type Transfer struct {
	Kind       TransferKind    `json:"kind"`
	TxID       string          `json:"tx_id"`
	From       string          `json:"from"`
	To         *string         `json:"to,omitempty"`
	Asset      string          `json:"asset"`
	Amount     string          `json:"amount"`
	TokenID    *string         `json:"token_id,omitempty"`
	FamilyData json.RawMessage `json:"family_data,omitempty"`
}

// BlockAdded carries a normalized tip block.
type BlockAdded struct {
	Envelope
	Height     uint64          `json:"height"`
	ID         string          `json:"id"`
	ParentID   string          `json:"parent_id"`
	Timestamp  uint64          `json:"timestamp"`
	Transfers  []Transfer      `json:"transfers"`
	Touched    []string        `json:"touched"`
	FamilyData json.RawMessage `json:"family_data,omitempty"`
}

// BlockReverted marks an orphaned block.
type BlockReverted struct {
	Envelope
	Height uint64 `json:"height"`
	ID     string `json:"id"`
}

// BlockConfirmed marks a block that reached confirmations.
type BlockConfirmed struct {
	Envelope
	Height uint64 `json:"height"`
	ID     string `json:"id"`
}

// BlockFinalized marks a final block.
type BlockFinalized struct {
	Envelope
	Height uint64 `json:"height"`
	ID     string `json:"id"`
}

// MempoolTxAdded is the first observation of a mempool transaction.
type MempoolTxAdded struct {
	Envelope
	TxID        string          `json:"tx_id"`
	From        string          `json:"from"`
	To          *string         `json:"to,omitempty"`
	Touched     []string        `json:"touched"`
	Transfers   []Transfer      `json:"transfers,omitempty"`
	FirstSeenAt time.Time       `json:"first_seen_at"`
	FamilyData  json.RawMessage `json:"family_data,omitempty"`
}

// MempoolTxUpdated is a change to an already observed mempool transaction.
type MempoolTxUpdated struct {
	Envelope
	TxID        string          `json:"tx_id"`
	From        string          `json:"from"`
	To          *string         `json:"to,omitempty"`
	Touched     []string        `json:"touched"`
	Transfers   []Transfer      `json:"transfers,omitempty"`
	FirstSeenAt time.Time       `json:"first_seen_at"`
	FamilyData  json.RawMessage `json:"family_data,omitempty"`
}

// MempoolTxRemoved means a mempool transaction left the pool.
type MempoolTxRemoved struct {
	Envelope
	TxID            string          `json:"tx_id"`
	From            string          `json:"from"`
	To              *string         `json:"to,omitempty"`
	Touched         []string        `json:"touched"`
	Transfers       []Transfer      `json:"transfers,omitempty"`
	FirstSeenAt     time.Time       `json:"first_seen_at"`
	Reason          MempoolReason   `json:"reason"`
	ReplacementTxID *string         `json:"replacement_tx_id,omitempty"`
	FamilyData      json.RawMessage `json:"family_data,omitempty"`
}

// Subscription is a compacted subscription mutation.
type Subscription struct {
	Envelope
	Address   string         `json:"address"`
	Op        SubscriptionOp `json:"op"`
	UpdatedAt time.Time      `json:"updated_at"`
}
