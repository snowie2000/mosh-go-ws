//go:build js && wasm

package main

import (
	"encoding/base64"
	"math"
	"strings"
	"syscall/js"

	mosh "github.com/unixshells/mosh-go"
)

func dimensions(a []js.Value) (int, int, bool) {
	if len(a) < 2 || a[0].Type() != js.TypeNumber || a[1].Type() != js.TypeNumber {
		return 0, 0, false
	}
	w, h := a[0].Float(), a[1].Float()
	return int(w), int(h), w >= 1 && h >= 1 && w <= 4096 && h <= 4096 && w*h <= 262144 && w == math.Trunc(w) && h == math.Trunc(h)
}

// moshCreate(base64Key, cols, rows, sendPacket) is synchronous. The socket
// must be open before creation: DialConnRaw emits the initial packet inline.
func moshCreate(_ js.Value, a []js.Value) interface{} {
	if len(a) != 4 || a[0].Type() != js.TypeString || a[3].Type() != js.TypeFunction {
		return js.Null()
	}
	cols, rows, ok := dimensions(a[1:])
	if !ok {
		return js.Null()
	}
	key, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(a[0].String(), "="))
	if err != nil {
		return js.Null()
	}
	ocb, err := mosh.NewOCB(key)
	if err != nil {
		return js.Null()
	}
	send := a[3]
	conn := mosh.NewPacketConn(func(packet []byte) error {
		buf := js.Global().Get("Uint8Array").New(len(packet))
		js.CopyBytesToJS(buf, packet)
		send.Invoke(buf)
		return nil
	})
	client, err := mosh.DialConnRaw(conn, ocb)
	if err != nil {
		conn.Close()
		return js.Null()
	}
	s := &session{client: client, packets: conn, tracker: newStateTracker(cols, rows)}
	client.Resize(uint16(cols), uint16(rows))
	client.Tick()
	go s.recvLoop()
	return s.jsObject()
}

func (s *session) receive(_ js.Value, a []js.Value) interface{} {
	if len(a) != 1 || a[0].Type() != js.TypeObject {
		return false
	}
	data := a[0]
	if data.InstanceOf(js.Global().Get("ArrayBuffer")) {
		data = js.Global().Get("Uint8Array").New(data)
	}
	if !data.InstanceOf(js.Global().Get("Uint8Array")) || data.Length() > mosh.MaxPacketSize {
		return false
	}
	b := make([]byte, data.Length())
	js.CopyBytesToGo(b, data)
	return s.packets.Feed(b)
}
