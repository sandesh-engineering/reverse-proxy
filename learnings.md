- Buffering vs Streaming responses
- Transfer encoding chunk transferring without content length (HTTP 1.1 feature)
- Read and Write buffer
- Need of timeouts
- Connection pooling and reuse as well as keeping alive the clients connections as it reduces the TCP overhead and clients can send multiple simultaneous requests via same connection. (Conditions only when the connection is safe to reuse: no error, mustClose is false, and the upstream didn't say Connection: close.)
- Load balancing from scratch, atomic counters as well as giving the proxy server the ability to choose the idle connection from the server that the LB assigned

MILESTONES:
MILESTONE 3 — Robust response handling

- Stream response instead of buffering entire body
- Handle chunked transfer encoding
- Handle responses without bodies
- Handle upstream disconnects
- Correctly handle hop-by-hop headers
- Handle timeouts

  MILESTONE 4 — Connection management

- Keep-alive
- Connection reuse
- Connection pooling
- Graceful shutdown

  MILESTONE 5 — Load balancing

- Multiple upstream servers
- Round-robin balancing
- Upstream health checks
- Failed upstream handling

  MILESTONE 6 — Advanced proxy features

- TLS termination
- Reverse proxy configuration
- Request routing
- Caching
- Metrics and observability
