package proxy

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"time"

	"github.com/sandesh-engineering/reverse-proxy/internal/httpwire"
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

	// A fresh pick per request, so even one keep-alive client is spread across servers.
	pool, err := s.balancer.GetNextUpstreamServer()
	if err != nil {
		return true, err
	}

	upstreamConn, resp, err := pool.Send(req)
	if err != nil {
		// Nothing has reached the client yet, so a timeout can still become a 504.
		if errors.Is(err, os.ErrDeadlineExceeded) {
			writeGatewayTimeout(conn)
		}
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

// writeGatewayTimeout is only valid before any of the real response has been sent.
func writeGatewayTimeout(conn net.Conn) {
	_, _ = io.WriteString(conn, "HTTP/1.1 504 Gateway Timeout\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
}
