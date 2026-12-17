package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sandesh-engineering/reverse-proxy/internal/loadbalancer"
	"github.com/sandesh-engineering/reverse-proxy/internal/proxy"
	"github.com/sandesh-engineering/reverse-proxy/internal/upstream"
)

const listenAddr = ":50"

var upstreamServersWithConfig = []upstream.Config{
	{
		Addr:          "localhost:5050",
		DialTimeout:   5 * time.Second,
		HeaderTimeout: 5 * time.Second,
		IdleTimeout:   30 * time.Second,
		MaxIdle:       20},
	{
		Addr:          "localhost:5051",
		DialTimeout:   5 * time.Second,
		HeaderTimeout: 5 * time.Second,
		IdleTimeout:   30 * time.Second,
		MaxIdle:       20,
	},
	{
		Addr:          "localhost:5052",
		DialTimeout:   5 * time.Second,
		HeaderTimeout: 5 * time.Second,
		IdleTimeout:   30 * time.Second,
		MaxIdle:       20,
	},
}

func main() {
	proxyCfg := proxy.Config{
		ClientReadTimeout: 10 * time.Second,
		ShutdownTimeout:   15 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		slog.Error("error listening", "addr", listenAddr, "err", err)
		os.Exit(1)
	}

	rrlb := &loadbalancer.LoadBalancerConfig{}
	// Register the servers into the loadbalancer
	for _, upstreamCfg := range upstreamServersWithConfig {
		pool := upstream.NewPool(upstreamCfg)
		if err := rrlb.RegisterUpstreams(pool); err != nil {
			slog.Error("error registering the pool into the loadbalancer", "error", err)
			os.Exit(1)
		}
	}

	rrlb.StartHealthChecks(ctx, 5*time.Second)

	server := proxy.New(proxyCfg, rrlb)
	server.Serve(ctx, listener)
}
