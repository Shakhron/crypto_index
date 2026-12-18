package rpc

import (
	"context"
	"fmt"

	gethrpc "github.com/ethereum/go-ethereum/rpc"
)

type gethCaller struct {
	client *gethrpc.Client
}

func (c *gethCaller) Call(ctx context.Context, result any, method string, args ...any) error {
	return c.client.CallContext(ctx, result, method, args...)
}

// DialHTTP opens a JSON-RPC HTTP client for url.
func DialHTTP(url string) (Caller, error) {
	client, err := gethrpc.DialHTTP(url)
	if err != nil {
		return nil, fmt.Errorf("rpc: dial http: %w", err)
	}
	return &gethCaller{client: client}, nil
}
