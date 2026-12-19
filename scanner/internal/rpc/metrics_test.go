package rpc

import (
	"errors"
	"testing"
	"time"
)

type fakeObserver struct {
	calls []string
	errs  int
}

func (o *fakeObserver) ObserveRPC(endpoint, method string, _ time.Duration, err error) {
	o.calls = append(o.calls, endpoint+":"+method)
	if err != nil {
		o.errs++
	}
}

func TestPoolMetrics(t *testing.T) {
	t.Run("should observe successful and failed rpc calls", func(t *testing.T) {
		ok := &fakeCaller{name: "ok"}
		bad := &fakeCaller{name: "bad", err: errors.New("down")}
		pool, err := NewPool([]Endpoint{
			{Name: "bad", Caller: bad, MaxRPS: 100},
			{Name: "ok", Caller: ok, MaxRPS: 100},
		})
		if err != nil {
			t.Fatal(err)
		}
		obs := &fakeObserver{}
		pool.SetObserver(obs)

		var result string
		if err := pool.Call(t.Context(), &result, "eth_blockNumber"); err != nil {
			t.Fatal(err)
		}
		if len(obs.calls) != 2 || obs.errs != 1 {
			t.Fatalf("calls=%v errs=%d", obs.calls, obs.errs)
		}
	})
}
