package rpc

import (
	"fmt"

	"crypto_index/scanner/internal/chain"
)

// DialPool opens HTTP callers for every endpoint in cfg and builds a [Pool].
func DialPool(cfg chain.Config) (*Pool, error) {
	endpoints := make([]Endpoint, 0, len(cfg.Endpoints))
	for _, endpoint := range cfg.Endpoints {
		caller, err := DialHTTP(endpoint.HTTP)
		if err != nil {
			return nil, fmt.Errorf("rpc: dial %s: %w", endpoint.Name, err)
		}
		endpoints = append(endpoints, Endpoint{
			Name:           endpoint.Name,
			Caller:         caller,
			MaxRPS:         endpoint.MaxRPS,
			SupportsTraces: endpoint.SupportsTraces,
		})
	}
	return NewPool(endpoints)
}
