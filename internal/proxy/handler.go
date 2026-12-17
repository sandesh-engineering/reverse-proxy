package proxy

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/sandesh-engineering/reverse-proxy/internal/httpwire"
	"github.com/sandesh-engineering/reverse-proxy/internal/upstream"
)

// handleConnection serves requests on one client connection (keep-alive).
func (s *Server) handleConnection(ctx context.Context, conn net.Conn) error {
	defer conn.Close()

	// One reader for the whole connection: it may already hold bytes of the next request.
	reader := bufio.NewReader(conn)

	for {
		isLast, err := s.handleSingleRequest(reader, conn)
		if err != nil {
			return err
		}
		if isLast || ctx.Err() != nil {
			return nil
		}
	}
}

// handleSingleRequest reports isLast = true when the client connection must close afterwards.
func (s *Server) handleSingleRequest(reader *bufio.Reader, conn net.Conn) (isLast bool, err error) {
	if err := conn.SetReadDeadline(time.Now().Add(s.cfg.ClientReadTimeout)); err != nil {
		return false, err
	}

	req, err := httpwire.ReadRequest(reader)
	if err != nil {
		// Client left or went idle between requests: a normal goodbye.
		if errors.Is(err, io.EOF) || errors.Is(err, os.ErrDeadlineExceeded) {
			return true, nil
		}
		return false, err
	}

	isLast = httpwire.WantsClose(req.Headers)
	httpwire.RemoveHopByHopHeaders(req.Headers)

	pool, upstreamConn, resp, err := s.pickAndSend(conn, req)
	if err != nil {
		return true, err
	}

	reusable := false
	defer func() {
		if reusable {
			pool.Put(upstreamConn)
		} else {
			upstreamConn.Close()
		}
	}()

	upstreamWantsClose := httpwire.WantsClose(resp.Headers)
	if upstreamWantsClose {
		isLast = true
	}
	httpwire.RemoveHopByHopHeaders(resp.Headers)

	clientWriter := bufio.NewWriter(conn)

	if err := httpwire.WriteResponseHead(clientWriter, resp); err != nil {
		return isLast, err
	}

	upstreamConn.StartBody()

	mustClose, err := httpwire.ForwardResponseBody(upstreamConn.Reader(), clientWriter, resp, req.Method)
	if err != nil {
		return true, err
	}

	reusable = !mustClose && !upstreamWantsClose

	return isLast || mustClose, nil
}

// pickAndSend picks a fresh server per request, so even one keep-alive client is
// spread across servers. A server that refuses the connection never saw the request,
// so it is marked down and the next one is tried. On error, the client has been
// sent an error response.
func (s *Server) pickAndSend(conn net.Conn, req *httpwire.Request) (*upstream.Pool, *upstream.Conn, *httpwire.ResponseHead, error) {
	var lastErr error

	for range s.balancer.Len() {
		pool, err := s.balancer.GetNextUpstreamServer()
		if err != nil {
			writeError(conn, "503 Service Unavailable")
			return nil, nil, nil, err
		}

		upstreamConn, resp, err := pool.Send(req)
		if err == nil {
			return pool, upstreamConn, resp, nil
		}

		// Checked before the timeout case: a dial timeout is also a deadline error.
		if isDialError(err) {
			if pool.SetHealthy(false) {
				slog.Warn("upstream is down", "addr", pool.Addr(), "err", err)
			}
			lastErr = err
			continue
		}

		if errors.Is(err, os.ErrDeadlineExceeded) {
			writeError(conn, "504 Gateway Timeout")
		} else {
			writeError(conn, "502 Bad Gateway")
		}
		return nil, nil, nil, err
	}

	writeError(conn, "502 Bad Gateway")
	return nil, nil, nil, fmt.Errorf("all upstreams failed: %w", lastErr)
}

func isDialError(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

// writeError is only valid before any of the real response has been sent.
func writeError(conn net.Conn, status string) {
	_, _ = io.WriteString(conn, "HTTP/1.1 "+status+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
}
