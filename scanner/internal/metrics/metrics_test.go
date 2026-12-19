package metrics

import (
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestMetrics(t *testing.T) {
	t.Run("should record head lag reorg and rpc errors", func(t *testing.T) {
		reg := prometheus.NewRegistry()
		m := New(reg, "eip155:1")

		m.SetHeadLag(4)
		if got := testutil.ToFloat64(m.headLag); got != 4 {
			t.Fatalf("lag %v", got)
		}

		m.ObserveReorg(3)
		if got := testutil.ToFloat64(m.reorgTotal); got != 1 {
			t.Fatalf("reorg total %v", got)
		}

		m.ObserveRPC("alchemy", "eth_blockNumber", 12*time.Millisecond, nil)
		m.ObserveRPC("alchemy", "eth_blockNumber", 8*time.Millisecond, errors.New("boom"))
		if got := testutil.ToFloat64(m.rpcErrors.WithLabelValues("alchemy", "eth_blockNumber")); got != 1 {
			t.Fatalf("rpc errors %v", got)
		}

		m.SetMempoolPending(3)
		if got := testutil.ToFloat64(m.mempoolPending); got != 3 {
			t.Fatalf("mempool pending %v", got)
		}
	})
}
