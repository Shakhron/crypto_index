package event

import (
	"strings"
)

// BlocksTopic returns the block event topic for a CAIP-2 chain id.
func BlocksTopic(chain string) string {
	return "network." + topicChain(chain) + ".blocks"
}

// MempoolTopic returns the mempool event topic for a CAIP-2 chain id.
func MempoolTopic(chain string) string {
	return "network." + topicChain(chain) + ".mempool"
}

// SubscriptionKey returns the compacted-topic key for a subscription.
func SubscriptionKey(chain, address string) string {
	return chain + ":" + strings.ToLower(address)
}

func topicChain(chain string) string {
	return strings.ReplaceAll(chain, ":", "-")
}
