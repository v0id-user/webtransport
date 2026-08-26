# webtransport

A WebTransport-over-HTTP/3 server built on [webtransport-go](https://github.com/quic-go/webtransport-go),
plus a small React client to poke at it. Peers join named rooms and every message
is broadcast to the room. Single process, in-memory: no broker, no horizontal
scaling.

- `main.go`: server setup and lifecycle. No router: every request on the listener
  is treated as a WebTransport upgrade, whatever its path. Creates the one `Hub`.
- `hub.go`: room membership and broadcast, guarded by a single `sync.RWMutex`.
- `peer.go`: one connected session plus its long-lived server→client stream.
- `protocol.go`: the wire types shared by both directions.
- `session.go`: per-session handling, covering the control-stream reader and
  the room-aware datagram reader.
- `client/`: Vite + React + TypeScript client.

## Protocol

Each session uses two long-lived streams, both opened once at connect time.

### Reliable lane

**Client → server** on one bidirectional *control* stream, newline-delimited JSON:

```json
{"t":"join","room":"general"}
{"t":"leave","room":"general"}
{"t":"msg","room":"general","body":"hello"}
```

The `room` field is an untrusted claim. The server checks it against that peer's
joined set before broadcasting anything.

**Server → client** on one unidirectional *event* stream. The stream never
closes, so EOF cannot delimit messages: every frame carries a 4-byte big-endian
length prefix followed by a JSON object.

```json
{"t":"welcome","self":"peer-1"}
{"t":"joined","room":"general","peers":2}
{"t":"left","room":"general"}
{"t":"presence","room":"general","from":"peer-2","body":"join","peers":2}
{"t":"msg","room":"general","from":"peer-1","body":"hello"}
{"t":"error","error":"not joined to room general"}
```

Broadcast includes the sender, so a window sees its own messages come back the
same way everyone else's arrive.

### Unreliable lane

Datagrams carry the same JSON, one object per datagram, and rooms work
identically: same `room` field, same membership check. Only the delivery
guarantee differs, and `msg` events are tagged `"lane":"datagram"` so the client
can tell them apart.

Two rules keep the lanes from stepping on each other:

- **Datagrams carry `msg` only.** `join` and `leave` stay reliable; a dropped
  join would silently desynchronise membership with no way to notice.
- **Errors always come back on the reliable lane**, so a refusal cannot itself
  be dropped.

A datagram is its own message boundary, so nothing is length-prefixed here. It
must fit in one datagram, so the client checks `maxDatagramSize` before sending.

## Running it

Generate a development certificate. Browsers only accept a self-signed
certificate through `serverCertificateHashes`, which requires ECDSA P-256 and a
validity window under 14 days. The script handles both.

```sh
./scripts/gencert.sh
```

Start the server. It prints the certificate hash the browser needs.

```sh
go run .
# webtransport: certificate hash (sha-256, base64): ayfMENjvPDSwZB6qChe3U/TdT+6LMECVrX04E59YbOw=
# webtransport: listening on udp :4433
```

Start the client and open http://localhost:5173.

```sh
cd client && bun install && bun dev
```

Paste the certificate hash into the form, or put it in `client/.env.local` as
`VITE_WT_CERT_HASH` so it is prefilled. Or just run `./startup.sh`, which
generates the certificate, writes the hash into `client/.env.local`, and starts
both processes.

To see rooms working, open two browser windows, connect both, join `general` in
each, and send a message from one. It lands in both logs. **Send to room
(stream)** and **Send to room (datagram)** put the same message on either lane.

WebTransport needs a Chromium-based browser. Safari and Firefox do not implement
it yet.

## Tests

```sh
go test -race ./...
```

The suite covers hub bookkeeping and runs real two-client sessions over the
loopback: broadcast delivery on both lanes, room isolation, rejection of a
spoofed room name on both lanes, refusal of `join` over a datagram, and
`LeaveAll` on both clean and abrupt disconnect. To check a stack that is already
running instead of an in-process one:

```sh
WT_LIVE_ADDR=127.0.0.1:4433 go test -run TestLiveStack -v
```

## Notes

- `-allowed-origins` defaults to `http://localhost:5173` for the dev client. This
  is CSRF protection. Set it to your real origins before deploying, or pass an
  empty value to fall back to a strict same-origin check.
- A publicly trusted certificate needs no hash at all; leave the client field
  empty in that case.
- `Peer.Send` holds the peer's own mutex across the stream write, to keep the
  length prefix and its payload from being split by a concurrent broadcast. The
  hub lock is never held across I/O: `Hub.fanOut` copies the recipient list
  under `RLock` and releases it before sending, so one stalled client cannot
  block joins and leaves.
- quic-go's `SendDatagram` blocks once 32 frames are queued, so peers do not
  call it from the fan-out. Each peer has a bounded queue drained by its own
  pump goroutine, and a full queue drops rather than waits. One congested peer
  must not stall a broadcast on the lane whose whole point is not to block.
