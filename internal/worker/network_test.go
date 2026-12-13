package worker

import (
	"context"
	"errors"
	"net"
	"sync"

	"google.golang.org/grpc/test/bufconn"
)

type network struct {
	mu       sync.Mutex
	listener *bufconn.Listener
	conns    []*stallableConn
	dials    int
}

func (n *network) attach(listener *bufconn.Listener) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.listener = listener
}

func (n *network) dial(ctx context.Context, _ string) (net.Conn, error) {
	n.mu.Lock()
	listener := n.listener
	n.dials++
	n.mu.Unlock()
	if listener == nil {
		return nil, errors.New("network is down")
	}
	conn, err := listener.DialContext(ctx)
	if err != nil {
		return nil, err
	}
	wrapped := &stallableConn{Conn: conn, closed: make(chan struct{})}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.conns = append(n.conns, wrapped)
	return wrapped, nil
}

func (n *network) dialCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.dials
}

func (n *network) disconnect() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.listener = nil
	for _, conn := range n.conns {
		conn.Conn.Close()
	}
	n.conns = nil
}

func (n *network) stall() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, conn := range n.conns {
		conn.stall()
	}
}

type stallableConn struct {
	net.Conn
	mu      sync.Mutex
	stalled bool
	once    sync.Once
	closed  chan struct{}
}

func (c *stallableConn) stall() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stalled = true
}

func (c *stallableConn) waitWhileStalled() error {
	c.mu.Lock()
	stalled := c.stalled
	c.mu.Unlock()
	if stalled {
		<-c.closed
		return net.ErrClosed
	}
	return nil
}

func (c *stallableConn) Read(buffer []byte) (int, error) {
	count, err := c.Conn.Read(buffer)
	if stallErr := c.waitWhileStalled(); stallErr != nil {
		return 0, stallErr
	}
	return count, err
}

func (c *stallableConn) Write(buffer []byte) (int, error) {
	if err := c.waitWhileStalled(); err != nil {
		return 0, err
	}
	return c.Conn.Write(buffer)
}

func (c *stallableConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}
