// Package upstream manages connections to the backend server.
package upstream

import (
	"bufio"
	"net"
	"time"
)

type Config struct {
	Addr          string
	DialTimeout   time.Duration
	HeaderTimeout time.Duration // per read of the response head
	IdleTimeout   time.Duration // longest gap between reads of the response body
	MaxIdle       int
}

// Conn keeps one reader for its whole life: buffered bytes must not be lost between requests.
type Conn struct {
	conn          net.Conn
	reader        *bufio.Reader
	timeoutReader *deadlineReader
	cfg           Config
}

func dial(cfg Config) (*Conn, error) {
	conn, err := net.DialTimeout("tcp", cfg.Addr, cfg.DialTimeout)
	if err != nil {
		return nil, err
	}

	timeoutReader := &deadlineReader{conn: conn, timeout: cfg.HeaderTimeout}
	return &Conn{
		conn:          conn,
		timeoutReader: timeoutReader,
		reader:        bufio.NewReader(timeoutReader),
		cfg:           cfg,
	}, nil
}

func (c *Conn) Reader() *bufio.Reader {
	return c.reader
}

// StartBody switches from the header timeout to the idle timeout.
func (c *Conn) StartBody() {
	c.timeoutReader.timeout = c.cfg.IdleTimeout
}

func (c *Conn) Close() error {
	return c.conn.Close()
}

// deadlineReader resets the read deadline before every Read,
// so a read fails only when no data arrives for timeout.
type deadlineReader struct {
	conn    net.Conn
	timeout time.Duration
}

func (r *deadlineReader) Read(p []byte) (int, error) {
	if err := r.conn.SetReadDeadline(time.Now().Add(r.timeout)); err != nil {
		return 0, err
	}

	return r.conn.Read(p)
}
