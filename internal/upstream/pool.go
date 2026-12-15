package upstream

import (
	"net"
	"sync/atomic"
)

// Pool holds idle connections to one upstream in a buffered channel;
// select with default makes Get and Put non-blocking.
type Pool struct {
	cfg     Config
	idle    chan *Conn
	healthy atomic.Bool
}

func NewPool(cfg Config) *Pool {
	p := &Pool{cfg: cfg, idle: make(chan *Conn, cfg.MaxIdle)}
	p.healthy.Store(true)
	return p
}

func (p *Pool) IsHealthy() bool {
	return p.healthy.Load()
}

// SetHealthy reports whether the state changed.
func (p *Pool) SetHealthy(healthy bool) (changed bool) {
	return p.healthy.Swap(healthy) != healthy
}

// Check reports whether the upstream accepts TCP connections.
func (p *Pool) Check() bool {
	conn, err := net.DialTimeout("tcp", p.cfg.Addr, p.cfg.DialTimeout)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

func (p *Pool) Addr() string {
	return p.cfg.Addr
}

// Get returns an idle connection (reused = true) or dials a new one.
func (p *Pool) Get() (c *Conn, reused bool, err error) {
	select {
	case c := <-p.idle:
		return c, true, nil
	default:
		c, err := dial(p.cfg)
		return c, false, err
	}
}

// Put closes the connection instead if the pool is full.
func (p *Pool) Put(c *Conn) {
	select {
	case p.idle <- c:
	default:
		c.Close()
	}
}

func (p *Pool) Close() {
	for {
		select {
		case c := <-p.idle:
			c.Close()
		default:
			return
		}
	}
}
