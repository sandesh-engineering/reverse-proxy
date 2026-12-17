package loadbalancer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/sandesh-engineering/reverse-proxy/internal/upstream"
)

// LoadBalancerConfig picks upstream servers in turn (round-robin) using a shared counter.
type LoadBalancerConfig struct {
	counter             atomic.Uint64
	upstreamServerPools []*upstream.Pool
}

func (rrlb *LoadBalancerConfig) RegisterUpstreams(pool *upstream.Pool) error {
	addr := pool.Addr()

	for _, upstreamServer := range rrlb.upstreamServerPools {
		if upstreamServer.Addr() == addr {
			return fmt.Errorf("server is already registered at address: %s", addr)
		}
	}

	rrlb.upstreamServerPools = append(rrlb.upstreamServerPools, pool)

	return nil
}

func (rrlb *LoadBalancerConfig) UnRegisterUpstream(addr string) error {
	i := slices.IndexFunc(rrlb.upstreamServerPools, func(pool *upstream.Pool) bool {
		return pool.Addr() == addr
	})
	if i == -1 {
		return fmt.Errorf("no server registered at address: %s", addr)
	}

	rrlb.upstreamServerPools[i].Close()
	rrlb.upstreamServerPools = slices.Delete(rrlb.upstreamServerPools, i, i+1)

	return nil
}

func (rrlb *LoadBalancerConfig) Len() int {
	return len(rrlb.upstreamServerPools)
}

func (rrlb *LoadBalancerConfig) GetNextUpstreamServer() (*upstream.Pool, error) {
	if len(rrlb.upstreamServerPools) <= 0 {
		return nil, errors.New("no servers registered yet")
	}

	// At most one full lap, so it can't loop forever when every server is down.
	for range len(rrlb.upstreamServerPools) {
		newCount := rrlb.counter.Add(1)
		selectedPool := rrlb.upstreamServerPools[int((newCount-1)%uint64(len(rrlb.upstreamServerPools)))]
		if selectedPool.IsHealthy() {
			return selectedPool, nil
		}
	}

	return nil, errors.New("no healthy servers")
}

// StartHealthChecks checks every server each interval until ctx is cancelled.
func (rrlb *LoadBalancerConfig) StartHealthChecks(ctx context.Context, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				rrlb.checkAll()
			}
		}
	}()
}

func (rrlb *LoadBalancerConfig) checkAll() {
	for _, pool := range rrlb.upstreamServerPools {
		healthy := pool.Check()
		if !pool.SetHealthy(healthy) {
			continue
		}

		if healthy {
			slog.Info("upstream is back", "addr", pool.Addr())
		} else {
			slog.Warn("upstream is down", "addr", pool.Addr())
		}
	}
}

func (rrlb *LoadBalancerConfig) Close() {
	for _, pool := range rrlb.upstreamServerPools {
		pool.Close()
	}
}
