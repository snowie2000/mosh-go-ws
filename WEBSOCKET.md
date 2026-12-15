# WebSocket integration

This fork adds a connected packet transport and browser bindings to snowie2000/mosh-go-ws at 8dca5c6. The new path uses a single application-owned WebSocket and opens zero UDP sockets. The upstream NewServer and moshConnect entry points still use UDP and WebTransport respectively. Use NewServerConn and moshCreate for the new path.

## Run the loopback demo

From the repository root with Go 1.26 or newer, build the separate example module and launch it from the root so it can find dist.

```sh
(cd examples/echo && go build -o ../../echo-demo .)
./echo-demo
```

Open the printed URL and click the button. The demo displays an annotated echo with ANSI control codes stripped. It runs an in-memory terminal substitute, never a shell. It uses Gorilla WebSocket in the example module only. To run the automated check in a second terminal, substitute the printed URL below (Node 24 tested).

```sh
node examples/echo/check.mjs http://127.0.0.1:PORT/
```

## Import the fork locally

The upstream module path is preserved. With the two repositories side by side, run this inside your application and import github.com/unixshells/mosh-go as mosh.

```sh
go mod edit -replace github.com/unixshells/mosh-go=../mosh-go-ws
go get github.com/unixshells/mosh-go@v0.0.0
```

## Go integration

Choose basic or Mosh mode at session creation. Keep your basic PTY byte forwarding unchanged. In Mosh mode the packet adapter and ServeRW own terminal I/O. Do not start a second reader on that PTY.

See examples/echo/main.go for a complete handler. Its first message is a JSON object containing the Base64 key. Subsequent messages each carry one binary datagram. For production, authenticate and authorize the terminal before setup, validate the origin, use WSS, and keep the session key out of URLs and logs. Generate a new key per session. Never restart a cipher with a reused key.

```go
key, encoded, err := mosh.GenerateKey()
if err != nil { return err }
// Send encoded to the authenticated client through your setup message.
if err := sendSetup(encoded); err != nil { return err }
packets := mosh.NewPacketConn(sendBinary)
srv, err := mosh.NewServerConn(packets, key)
if err != nil { return err }
defer srv.Close()
// Register packets.Feed and srv.Close in your existing dispatcher here.
return srv.ServeRW(terminal, resize)
```

sendBinary has type func([]byte) error. Serialize writes through your socket writer. Bound write time and copy data retained asynchronously. Feed each incoming Mosh payload to packets.Feed exactly once. A false result means invalid length, a closed adapter, or a full 64-packet queue. Terminate the affected session on failure. For multiplexed sockets, strip your envelope first and route each terminal separately. The payload limit is mosh.MaxPacketSize. Route file transfer and control messages separately. Call srv.Close on disconnect. PacketConn never closes your WebSocket.

ServeRW blocks and closes its supplied terminal on shutdown. Its Close method must unblock pending I/O. Use a detachable terminal wrapper if your application retains PTYs. The example ends the session on disconnect. Transparent reconnect and state restoration are outside this adapter. The resize callback receives uint16 columns and rows. Dimensions are limited to 4096 per axis and 262144 cells.

## Browser and xterm.js

Serve dist/wasm_exec.js, dist/mosh.wasm and dist/mosh.js together. Load wasm_exec.js as a classic script. Load WASM before opening a Mosh session so that you can select basic mode on initialization failure.

```js
import { loadMosh, attachMosh } from "./dist/mosh.js";
await loadMosh();
// After the dedicated WebSocket opens and the authenticated setup supplies key
const dispose = attachMosh(ws, key, terminal);
// On teardown call dispose() and close your socket.
```

The helper uses xterm.js onData, onResize and write. It owns their subscriptions and a 10 ms timer. It leaves socket creation and normal closure to the caller. Local echo prediction defaults off in the JS helper. Supply a fourth argument such as () => echoEnabled only when the host knows echo is safe. The predictor can display passwords in a no-echo prompt. The echo demo enables prediction for its fixed test message. Unknown escape sequences and graphics may be lost through terminal emulation, so retain basic mode for exact byte forwarding.

For a multiplexed socket use createMosh instead, with one instance per terminal.

```js
import { createMosh } from "./dist/mosh.js";
const backend = createMosh(key, term.cols, term.rows,
  bytes => sendFrame(id, bytes), text => term.write(text), handleFailure);
// In your existing handlers
backend.receive(bytes); // Uint8Array or ArrayBuffer, check the boolean result
backend.send(text, echoEnabled);
backend.resize(cols, rows);
backend.close();
```

The low-level global moshCreate(key, cols, rows, sendPacket) returns a session synchronously or null for invalid arguments. The callback can run during construction and must not throw. The raw methods are receive, send, resize, tick, poll and close. Raw send(text) retains upstream prediction behavior, send(text, false) suppresses it. Call raw close once and discard all references. Prefer the helper for idempotent cleanup. WebSocket delivery retains TCP head-of-line blocking.

## Build and verify

```sh
go test -race ./...
go vet ./...
GOOS=js GOARCH=wasm CGO_ENABLED=0 go build -trimpath -tags osusergo -ldflags="-s -w" -o dist/mosh.wasm ./cmd/mosh-wasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" dist/
```

The bundled WASM and runtime were built with Go 1.26.0. Keep these two files paired. The Windows cross-build checks compilation only. Supply a Windows terminal implementation to ServeRW or continue using basic mode there.
