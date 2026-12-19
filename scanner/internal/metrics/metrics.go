// Package metrics exposes scanner ingest Prometheus metrics.
package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics records scanner tip-path observability signals.
type Metrics struct {
	chain          string
	headLag        prometheus.Gauge
	reorgTotal     prometheus.Counter
	reorgDepth     prometheus.Histogram
	rpcLatency     *prometheus.HistogramVec
	rpcErrors      *prometheus.CounterVec
	mempoolPending prometheus.Gauge
}

// New registers scanner metrics on reg.
func New(reg prometheus.Registerer, chain string) *Metrics {
	m := &Metrics{
		chain: chain,
		headLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "head_lag_blocks",
			Help:        "Network head minus processed head.",
			ConstLabels: prometheus.Labels{"chain": chain},
		}),
		reorgTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "reorg_total",
			Help:        "Number of detected reorganizations.",
			ConstLabels: prometheus.Labels{"chain": chain},
		}),
		reorgDepth: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:        "reorg_depth",
			Help:        "Depth of detected reorganizations in blocks.",
			ConstLabels: prometheus.Labels{"chain": chain},
			Buckets:     []float64{1, 2, 4, 8, 16, 32, 64, 128},
		}),
		rpcLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "rpc_request_duration_seconds",
			Help:    "JSON-RPC request duration.",
			Buckets: prometheus.DefBuckets,
		}, []string{"endpoint", "method"}),
		rpcErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rpc_errors_total",
			Help: "JSON-RPC request errors.",
		}, []string{"endpoint", "method"}),
		mempoolPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "mempool_pending",
			Help:        "Tracked pending transactions.",
			ConstLabels: prometheus.Labels{"chain": chain},
		}),
	}
	reg.MustRegister(m.headLag, m.reorgTotal, m.reorgDepth, m.rpcLatency, m.rpcErrors, m.mempoolPending)
	return m
}

// SetMempoolPending records the number of tracked pending transactions.
func (m *Metrics) SetMempoolPending(n float64) {
	if m == nil {
		return
	}
	m.mempoolPending.Set(n)
}

// SetHeadLag records network head minus processed head.
func (m *Metrics) SetHeadLag(blocks float64) {
	if m == nil {
		return
	}
	m.headLag.Set(blocks)
}

// ObserveReorg records one reorganization of the given depth.
func (m *Metrics) ObserveReorg(depth int) {
	if m == nil || depth <= 0 {
		return
	}
	m.reorgTotal.Inc()
	m.reorgDepth.Observe(float64(depth))
}

// ObserveRPC records one JSON-RPC attempt.
func (m *Metrics) ObserveRPC(endpoint, method string, duration time.Duration, err error) {
	if m == nil {
		return
	}
	m.rpcLatency.WithLabelValues(endpoint, method).Observe(duration.Seconds())
	if err != nil {
		m.rpcErrors.WithLabelValues(endpoint, method).Inc()
	}
}
