package mosh

import (
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// MaxPacketSize is the maximum complete wire packet accepted by this adapter.
const MaxPacketSize = maxPayload + 64

// PacketConn adapts an application's message dispatcher to Conn. The caller
// owns framing, authentication, write serialization and socket lifetime.
type PacketConn struct {
	send     func([]byte) error
	packets  chan []byte
	done     chan struct{}
	once     sync.Once
	mu       sync.Mutex
	deadline time.Time
	changed  chan struct{}
}

// NewPacketConn calls send once per outgoing datagram. The callback must
// finish promptly (use a bounded queue or write deadline) and copy retained data.
func NewPacketConn(send func([]byte) error) *PacketConn {
	return &PacketConn{send: send, packets: make(chan []byte, 64), done: make(chan struct{}), changed: make(chan struct{})}
}

// Feed copies one incoming binary message. False means closed, malformed or
// queue full. A dispatcher must never block the browser event loop.
func (c *PacketConn) Feed(b []byte) bool {
	if len(b) < minDatagram || len(b) > MaxPacketSize {
		return false
	}
	select {
	case <-c.done:
		return false
	default:
	}
	select {
	case c.packets <- append([]byte(nil), b...):
		return true
	default:
		return false
	}
}
func (c *PacketConn) Read(b []byte) (int, error) {
	for {
		c.mu.Lock()
		deadline, changed := c.deadline, c.changed
		c.mu.Unlock()
		var timeout <-chan time.Time
		var timer *time.Timer
		if !deadline.IsZero() {
			if !time.Now().Before(deadline) {
				return 0, os.ErrDeadlineExceeded
			}
			timer = time.NewTimer(time.Until(deadline))
			timeout = timer.C
		}
		select {
		case <-changed:
			if timer != nil {
				timer.Stop()
			}
			continue
		case <-c.done:
			if timer != nil {
				timer.Stop()
			}
			return 0, net.ErrClosed
		case <-timeout:
			return 0, os.ErrDeadlineExceeded
		case p := <-c.packets:
			if timer != nil {
				timer.Stop()
			}
			if len(b) < len(p) {
				return 0, io.ErrShortBuffer
			}
			return copy(b, p), nil
		}
	}
}
func (c *PacketConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline = t
	close(c.changed)
	c.changed = make(chan struct{})
	return nil
}
func (c *PacketConn) Write(b []byte) (int, error) {
	select {
	case <-c.done:
		return 0, net.ErrClosed
	default:
	}
	if c.send == nil {
		return 0, io.ErrClosedPipe
	}
	if err := c.send(b); err != nil {
		return 0, err
	}
	return len(b), nil
}
func (c *PacketConn) Close() error { c.once.Do(func() { close(c.done) }); return nil }
