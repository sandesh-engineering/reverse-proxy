package loadbalancer

import (
	"context"
	"time"
)

func (lb *LoadBalancerConfig) CheckServerHealthStatus(ctx context.Context, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return 
			case <-ticker.C:
				for _, pool := range lb.upstreamServerPools {
					pool.SetHealthy(pool.Check())
				}
			}
		}
	}()
}
