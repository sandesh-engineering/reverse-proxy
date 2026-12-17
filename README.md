# Reverse Proxy

An HTTP/1.1 reverse proxy written from scratch in Go on raw TCP, without `net/http`, to learn how proxies actually work.

## Table of Contents

- [TL;DR](#tldr)
- [What It Does](#what-it-does)
- [Project Layout](#project-layout)
- [Run It](#run-it)
- [Milestones](#milestones)
- [Technical Decisions](#technical-decisions)
- [Breaking Points](#breaking-points)
- [Future Improvements](#future-improvements)

## TL;DR

- **Why:** to learn Go and what a proxy does underneath a library like `net/http/httputil`.
- **What:** a proxy on `:50` that forwards requests to a set of backends, round-robin.
- **What worked:** streaming, chunked bodies, keep-alive, connection pooling, graceful shutdown, health checks and failover.
- **Next:** TLS, configuration, routing, caching and metrics.

## What It Does

- **Parse:** reads the request line, headers and body straight off the TCP connection.
- **Strip:** removes hop-by-hop headers such as `Connection` and `Keep-Alive` before forwarding.
- **Balance:** picks a backend per request, in turn, skipping unhealthy ones.
- **Reuse:** keeps idle connections to each backend in a pool instead of dialing every time.
- **Stream:** forwards the response body as it arrives, including chunked bodies.
- **Keep alive:** serves many requests on one client connection.
- **Recover:** if a backend refuses the connection, marks it down and tries the next one.
- **Check:** probes every backend every 5s and brings recovered ones back.
- **Fail clearly:** answers `502`, `503` or `504` instead of dropping the connection.
- **Shut down gracefully:** on Ctrl+C, stops accepting and lets in-flight requests finish.

## Project Layout

- `cmd/proxy`: startup, config and wiring.
- `cmd/server`: a small test backend that reports which port answered.
- `internal/httpwire`: the HTTP/1.1 wire format. No networking.
- `internal/upstream`: backend connections, timeouts, the pool and health state.
- `internal/loadbalancer`: round-robin picking and the health checker.
- `internal/proxy`: the accept loop, keep-alive handling, failover and shutdown.

## Run It

Start three backends and the proxy, each in its own terminal:

```bash
go run ./cmd/server -addr :5050
go run ./cmd/server -addr :5051
go run ./cmd/server -addr :5052
go run ./cmd/proxy
```

Send a few requests:

```bash
for i in 1 2 3 4; do curl -s http://localhost:50/; done
```

Responses rotate across `:5050`, `:5051` and `:5052`. Stop one backend and the rest keep answering.

## Milestones

- **1–2: Basic proxy.** Forward a request and its response.
- **3: Robust responses.** Streaming, chunked encoding, bodiless responses, disconnects, hop-by-hop headers, timeouts.
- **4: Connection management.** Keep-alive, connection reuse, pooling, graceful shutdown.
- **5: Load balancing.** Multiple backends, round-robin, health checks, failed backend handling.
- **6: Advanced features (next).** TLS termination, configuration, routing, caching, metrics.

Notes from each milestone are in [learnings.md](learnings.md).

## Technical Decisions

### 1. Raw TCP instead of `net/http`

- **Used:** `net.Conn` plus `bufio`, with request and response parsing written by hand.
- **Instead of:** `net/http` and `httputil.ReverseProxy`.
- **Breaks when:** clients send HTTP/2, request bodies without a `Content-Length`, or anything else outside the subset handled here.

### 2. A buffered channel as the connection pool

- **Used:** `chan *Conn` with `select` and `default` for non-blocking get and put.
- **Instead of:** a mutex-guarded slice.
- **Breaks when:** you need per-connection idle expiry. A pooled connection can go stale, so the proxy retries once on a fresh one.

### 3. Round-robin with an atomic counter

- **Used:** `atomic.Uint64`, so concurrent requests never get the same turn.
- **Instead of:** a mutex, or a hash of the client IP.
- **Breaks when:** backends differ in capacity or some requests are much heavier, since every backend gets the same share.

### 4. Active and passive health checks

- **Used:** a TCP dial to every backend every 5s, plus marking a backend down the moment a real request fails to connect.
- **Instead of:** an HTTP `/health` endpoint.
- **Breaks when:** a backend accepts connections but returns errors. A TCP check sees it as healthy.

### 5. Retry only when the request never reached the backend

- **Used:** retry on dial errors only.
- **Instead of:** retrying every failure.
- **Breaks when:** a backend dies mid-response. That request fails, because part of the response may already be at the client.

## Breaking Points

- **Config is hard-coded** in `cmd/proxy/main.go`. Changing backends needs a rebuild.
- **Backends are fixed at startup.** Registering or removing one while serving is not safe for concurrent use.
- **Request bodies are read fully into memory.** They are not streamed.
- **Headers are a map**, so repeated headers such as `Set-Cookie` keep only the last value.

## Future Improvements

- **TLS:** terminate HTTPS at the proxy.
- **Configuration:** load backends and timeouts from a file.
- **Routing:** send paths or hosts to different backend groups.
- **Caching:** serve repeated `GET` responses without hitting a backend.
- **Metrics:** request counts, latencies and backend health on a `/metrics` endpoint.
