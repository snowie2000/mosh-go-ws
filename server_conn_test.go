//go:build !js

package mosh

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

func TestConnectedServer(t *testing.T) {
	key, _, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	var a, b *PacketConn
	a = NewPacketConn(func(p []byte) error {
		if !b.Feed(p) {
			return io.ErrClosedPipe
		}
		return nil
	})
	b = NewPacketConn(func(p []byte) error {
		if !a.Feed(p) {
			return io.ErrClosedPipe
		}
		return nil
	})
	srv, err := NewServerConn(a, key)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if srv.Port() != 0 || srv.udp != nil {
		t.Fatal("unexpected UDP binding")
	}
	rw, peer := net.Pipe()
	defer peer.Close()
	peer.SetDeadline(time.Now().Add(4 * time.Second))
	size := make(chan [2]uint16, 4)
	ended := make(chan error, 1)
	go func() { ended <- srv.ServeRW(rw, func(w, h uint16) { size <- [2]uint16{w, h} }) }()
	ocb, err := NewOCB(key)
	if err != nil {
		t.Fatal(err)
	}
	c, err := DialConn(b, ocb)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Resize(92, 31)
	select {
	case v := <-size:
		if v != [2]uint16{92, 31} {
			t.Fatal(v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("resize timeout")
	}
	c.Send([]byte("ping"))
	msg := make([]byte, 4)
	if _, err := io.ReadFull(peer, msg); err != nil || string(msg) != "ping" {
		t.Fatal(string(msg), err)
	}
	if _, err := peer.Write([]byte("reply")); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(3 * time.Second); ; {
		if bytes.Contains(c.Recv(100*time.Millisecond), []byte("reply")) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("output timeout")
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); srv.Close() }()
	}
	wg.Wait()
	select {
	case err := <-ended:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServeRW hung")
	}
}

func TestPacketConn(t *testing.T) {
	conn := NewPacketConn(nil)
	if _, err := NewServerConn(conn, []byte("bad")); err == nil {
		t.Fatal("accepted bad key")
	}
	if conn.Feed(nil) || conn.Feed(make([]byte, MaxPacketSize+1)) {
		t.Fatal("invalid packet accepted")
	}
	data := make([]byte, 40)
	if !conn.Feed(data) {
		t.Fatal("packet lost")
	}
	data[0] = 1
	if n, err := conn.Read(data); err != nil || n != 40 || data[0] != 0 {
		t.Fatal("message copy", n, err)
	}
	done := make(chan error, 1)
	go func() { _, err := conn.Read(data); done <- err }()
	conn.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	select {
	case err := <-done:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("read deadline ignored")
	}
	conn.SetReadDeadline(time.Time{})
	conn.Close()
	if _, err := conn.Read(data); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	if conn.Feed(data) {
		t.Fatal("accepted after close")
	}
}

func TestConnectedWriteFailure(t *testing.T) {
	sentinel := errors.New("socket failed")
	conn := NewPacketConn(func([]byte) error { return sentinel })
	srv, err := NewServerConn(conn, make([]byte, 16))
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	rw, peer := net.Pipe()
	defer peer.Close()
	ended := make(chan error, 1)
	go func() { ended <- srv.ServeRW(rw, nil) }()
	peer.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err := peer.Write([]byte("trigger")); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ended:
		if !errors.Is(err, sentinel) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("write failure hung")
	}
}
