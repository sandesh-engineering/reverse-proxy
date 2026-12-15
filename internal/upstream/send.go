package upstream

import (
	"bufio"
	"errors"
	"os"

	"github.com/sandesh-engineering/reverse-proxy/internal/httpwire"
)

// Send writes the request and reads the response head. A pooled connection
// may have been closed by upstream while idle, so it retries once on a fresh one.
// On error, the connection is already closed.
func (p *Pool) Send(req *httpwire.Request) (*Conn, *httpwire.ResponseHead, error) {
	c, reused, err := p.Get()
	if err != nil {
		return nil, nil, err
	}

	resp, err := c.writeRequestReadHead(req)

	// No retry on timeout: upstream is alive but slow (the 504 case).
	if err != nil && reused && !errors.Is(err, os.ErrDeadlineExceeded) {
		c.Close()

		c, err = dial(p.cfg)
		if err != nil {
			return nil, nil, err
		}

		resp, err = c.writeRequestReadHead(req)
	}

	if err != nil {
		c.Close()
		return nil, nil, err
	}

	return c, resp, nil
}

func (c *Conn) writeRequestReadHead(req *httpwire.Request) (*httpwire.ResponseHead, error) {
	c.timeoutReader.timeout = c.cfg.HeaderTimeout

	if err := httpwire.WriteRequest(bufio.NewWriter(c.conn), req); err != nil {
		return nil, err
	}

	return httpwire.ReadResponseHead(c.reader)
}
