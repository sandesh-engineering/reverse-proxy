// Package proxy accepts client connections and forwards their requests upstream.
package proxy

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/sandesh-engineering/reverse-proxy/internal/loadbalancer"
)

type Config struct {
	ClientReadTimeout time.Duration
	// Keep longer than ClientReadTimeout, so idle keep-alive clients time out first.
	ShutdownTimeout time.Duration
}

type Server struct {
	cfg      Config
	balancer *loadbalancer.LoadBalancerConfig
}

func New(cfg Config, balancer *loadbalancer.LoadBalancerConfig) *Server {
	return &Server{cfg: cfg, balancer: balancer}
}

// Serve accepts connections until ctx is cancelled, then shuts down gracefully.
func (s *Server) Serve(ctx context.Context, listener net.Listener) {
	// Closing the listener makes the blocked Accept return an error.
	go func() {
		<-ctx.Done()
		listener.Close()
	}()

	var wg sync.WaitGroup

	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			slog.Error("error accepting connection", "err", err)
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.handleConnection(ctx, conn); err != nil {
				slog.Error("error handling connection", "client", conn.RemoteAddr().String(), "err", err)
			}
		}()
	}

	s.shutdown(&wg)
}

func (s *Server) shutdown(wg *sync.WaitGroup) {
	slog.Info("shutting down, waiting for connections to finish")

	// wg.Wait can't be a select case, so a goroutine turns it into a channel close.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("all connections finished")
	case <-time.After(s.cfg.ShutdownTimeout):
		slog.Warn("shutdown timeout reached, closing remaining connections")
	}

	s.balancer.Close()
}
