package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
)

// startServer brings up the real server wiring -- same handleSession, same
// single shared Hub -- on an ephemeral port.
func startServer(t *testing.T) (addr string, tlsCfg *tls.Config) {
	t.Helper()

	cert := selfSignedCert(t)
	h3 := &http3.Server{
		TLSConfig: http3.ConfigureTLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}}),
		QUICConfig: &quic.Config{
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
		},
	}
	webtransport.ConfigureHTTP3Server(h3)

	srv := &webtransport.Server{H3: h3, CheckOrigin: func(*http.Request) bool { return true }}

	// Exactly the point of the change: ONE hub for the process.
	hub := NewHub()
	h3.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sess, err := srv.Upgrade(w, r)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		go handleSession(hub, sess)
	})

	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go srv.Serve(conn)
	t.Cleanup(func() { srv.Close() })

	return conn.LocalAddr().String(), &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{http3.NextProtoH3},
	}
}

func selfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// testClient is a browser stand-in: one control stream out, one event stream in.
type testClient struct {
	t       *testing.T
	tr      *webtransport.Transport
	sess    *webtransport.Session
	control *webtransport.Stream
	events  *webtransport.ReceiveStream
	udp     *net.UDPConn // the client's socket, for simulating a hard drop
}

func dialClient(t *testing.T, addr string, tlsCfg *tls.Config) *testClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Dial through a socket we hold on to, so a test can make this client
	// vanish without sending CONNECTION_CLOSE.
	var udp *net.UDPConn
	tr := &webtransport.Transport{
		TLSClientConfig: tlsCfg,
		QUICConfig: &quic.Config{
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
			MaxIdleTimeout:                   2 * time.Second,
			// Without this an idle client would hit the short timeout too, and
			// TestAbruptDisconnect could not tell a dead peer from a quiet one.
			KeepAlivePeriod: 300 * time.Millisecond,
		},
		DialAddr: func(ctx context.Context, addr string, tlsCfg *tls.Config, cfg *quic.Config) (*quic.Conn, error) {
			remote, err := net.ResolveUDPAddr("udp", addr)
			if err != nil {
				return nil, err
			}
			udp, err = net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				return nil, err
			}
			return quic.Dial(ctx, udp, remote, tlsCfg, cfg)
		},
	}
	_, sess, err := tr.Dial(ctx, fmt.Sprintf("https://%s/", addr), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { tr.Close() })

	// The server opens the event stream at session start.
	evt, err := sess.AcceptUniStream(ctx)
	if err != nil {
		t.Fatalf("accept event stream: %v", err)
	}
	control, err := sess.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open control stream: %v", err)
	}

	c := &testClient{t: t, tr: tr, sess: sess, control: control, events: evt, udp: udp}
	// First frame is always the welcome.
	if ev := c.next(); ev.T != evWelcome {
		t.Fatalf("first event = %q, want %q", ev.T, evWelcome)
	}
	return c
}

func (c *testClient) send(cmd Command) {
	c.t.Helper()
	b, _ := json.Marshal(cmd)
	if _, err := c.control.Write(append(b, '\n')); err != nil {
		c.t.Fatalf("write command: %v", err)
	}
}

// sendDatagram writes one command on the unreliable lane.
func (c *testClient) sendDatagram(cmd Command) {
	c.t.Helper()
	b, _ := json.Marshal(cmd)
	if err := c.sess.SendDatagram(b); err != nil {
		c.t.Fatalf("send datagram: %v", err)
	}
}

// nextDatagram reads one event off the unreliable lane.
func (c *testClient) nextDatagram() Event {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	b, err := c.sess.ReceiveDatagram(ctx)
	if err != nil {
		c.t.Fatalf("receive datagram: %v", err)
	}
	var ev Event
	if err := json.Unmarshal(b, &ev); err != nil {
		c.t.Fatalf("decode datagram %q: %v", b, err)
	}
	return ev
}

// next reads one length-prefixed frame off the event stream.
func (c *testClient) next() Event {
	c.t.Helper()
	// Without a deadline a missing event would hang the test instead of failing.
	if err := c.events.SetReadDeadline(time.Now().Add(15 * time.Second)); err != nil {
		c.t.Fatalf("set read deadline: %v", err)
	}

	var hdr [4]byte
	if _, err := io.ReadFull(c.events, hdr[:]); err != nil {
		c.t.Fatalf("read frame header: %v", err)
	}
	buf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
	if _, err := io.ReadFull(c.events, buf); err != nil {
		c.t.Fatalf("read frame body: %v", err)
	}
	var ev Event
	if err := json.Unmarshal(buf, &ev); err != nil {
		c.t.Fatalf("decode event %q: %v", buf, err)
	}
	return ev
}

// waitFor drains events until one of type typ arrives.
func (c *testClient) waitFor(typ string) Event {
	c.t.Helper()
	return c.waitUntil(typ, func(Event) bool { return true })
}

// waitUntil drains events until one of type typ satisfies match.
func (c *testClient) waitUntil(typ string, match func(Event) bool) Event {
	c.t.Helper()
	for i := 0; i < 20; i++ {
		if ev := c.next(); ev.T == typ && match(ev) {
			return ev
		}
	}
	c.t.Fatalf("no matching %q event arrived", typ)
	return Event{}
}

// TestTwoPeersSeeEachOther is the acceptance criterion: two clients both joined
// to "general", a message from one appears in both.
func TestTwoPeersSeeEachOther(t *testing.T) {
	addr, tlsCfg := startServer(t)

	a := dialClient(t, addr, tlsCfg)
	b := dialClient(t, addr, tlsCfg)

	a.send(Command{T: cmdJoin, Room: "general"})
	a.waitFor(evJoined)
	b.send(Command{T: cmdJoin, Room: "general"})
	if ev := b.waitFor(evJoined); ev.Peers != 2 {
		t.Fatalf("room holds %d peers, want 2", ev.Peers)
	}

	a.send(Command{T: cmdMsg, Room: "general", Body: "hello rooms"})

	got := a.waitFor(evMessage)
	if got.Body != "hello rooms" {
		t.Fatalf("sender saw body %q", got.Body)
	}
	got = b.waitFor(evMessage)
	if got.Body != "hello rooms" {
		t.Fatalf("other peer saw body %q", got.Body)
	}
	if got.Room != "general" {
		t.Fatalf("message tagged room %q", got.Room)
	}
}

// TestRoomIsolation proves the room field actually routes: a peer in another
// room must not receive the message.
func TestRoomIsolation(t *testing.T) {
	addr, tlsCfg := startServer(t)

	a := dialClient(t, addr, tlsCfg)
	b := dialClient(t, addr, tlsCfg)

	a.send(Command{T: cmdJoin, Room: "general"})
	a.waitFor(evJoined)
	b.send(Command{T: cmdJoin, Room: "other"})
	b.waitFor(evJoined)

	a.send(Command{T: cmdMsg, Room: "general", Body: "private"})
	if ev := a.waitFor(evMessage); ev.Body != "private" {
		t.Fatalf("sender did not receive own message")
	}

	// b should see nothing. Send it a message in its own room and assert that
	// is the first thing it sees.
	b.send(Command{T: cmdMsg, Room: "other", Body: "mine"})
	if ev := b.waitFor(evMessage); ev.Body != "mine" {
		t.Fatalf("peer in another room received %q -- rooms leak", ev.Body)
	}
}

// TestSpoofedRoomRejected covers the untrusted-claim rule: naming a room you
// never joined must be refused, not delivered.
func TestSpoofedRoomRejected(t *testing.T) {
	addr, tlsCfg := startServer(t)

	victim := dialClient(t, addr, tlsCfg)
	attacker := dialClient(t, addr, tlsCfg)

	victim.send(Command{T: cmdJoin, Room: "general"})
	victim.waitFor(evJoined)

	// attacker never joined "general".
	attacker.send(Command{T: cmdMsg, Room: "general", Body: "injected"})
	if ev := attacker.waitFor(evError); ev.Error == "" {
		t.Fatal("spoofed room did not produce an error")
	}

	// The victim must not have received the injected message. Prove it by
	// sending a legitimate one and checking it arrives first.
	victim.send(Command{T: cmdMsg, Room: "general", Body: "legit"})
	if ev := victim.waitFor(evMessage); ev.Body != "legit" {
		t.Fatalf("victim received %q -- spoofed message leaked", ev.Body)
	}
}

// TestLeaveStopsDelivery checks Leave actually revokes access.
func TestLeaveStopsDelivery(t *testing.T) {
	addr, tlsCfg := startServer(t)

	a := dialClient(t, addr, tlsCfg)
	a.send(Command{T: cmdJoin, Room: "general"})
	a.waitFor(evJoined)
	a.send(Command{T: cmdLeave, Room: "general"})
	a.waitFor(evLeft)

	a.send(Command{T: cmdMsg, Room: "general", Body: "after leaving"})
	if ev := a.waitFor(evError); ev.Error == "" {
		t.Fatal("message after leaving was accepted")
	}
}

// TestCleanDisconnectLeavesRooms covers the deferred LeaveAll when the client
// closes its session properly, as a browser does on tab close.
func TestCleanDisconnectLeavesRooms(t *testing.T) {
	addr, tlsCfg := startServer(t)

	a := dialClient(t, addr, tlsCfg)
	b := dialClient(t, addr, tlsCfg)

	a.send(Command{T: cmdJoin, Room: "general"})
	a.waitFor(evJoined)
	b.send(Command{T: cmdJoin, Room: "general"})
	b.waitFor(evJoined)

	b.sess.CloseWithError(0, "bye")

	// a has already been told about b's join, so wait for the departure notice.
	ev := a.waitUntil(evPresence, func(e Event) bool { return e.Body == cmdLeave })
	if ev.Peers != 1 {
		t.Fatalf("room holds %d peers after disconnect, want 1", ev.Peers)
	}
}

// TestAbruptDisconnectLeavesRooms is the harsher case from the spec: the client
// vanishes without a CONNECTION_CLOSE. The server only learns of it via the idle
// timeout, and the deferred LeaveAll must still run.
func TestAbruptDisconnectLeavesRooms(t *testing.T) {
	addr, tlsCfg := startServer(t)

	a := dialClient(t, addr, tlsCfg)
	b := dialClient(t, addr, tlsCfg)

	a.send(Command{T: cmdJoin, Room: "general"})
	a.waitFor(evJoined)
	b.send(Command{T: cmdJoin, Room: "general"})
	b.waitFor(evJoined)

	// Pull the socket out from under b. No close frame is ever sent.
	if err := b.udp.Close(); err != nil {
		t.Fatalf("closing client socket: %v", err)
	}

	ev := a.waitUntil(evPresence, func(e Event) bool { return e.Body == cmdLeave })
	if ev.Peers != 1 {
		t.Fatalf("room holds %d peers after abrupt disconnect, want 1", ev.Peers)
	}
}

// TestLiveStack runs the acceptance check against an already-running server
// instead of an in-process one, so the shipped binary is exercised end to end:
//
//	./startup.sh &
//	WT_LIVE_ADDR=127.0.0.1:4433 go test -run TestLiveStack -v
func TestLiveStack(t *testing.T) {
	addr := os.Getenv("WT_LIVE_ADDR")
	if addr == "" {
		t.Skip("set WT_LIVE_ADDR to test against a running server")
	}
	tlsCfg := &tls.Config{InsecureSkipVerify: true, NextProtos: []string{http3.NextProtoH3}}

	a := dialClient(t, addr, tlsCfg)
	b := dialClient(t, addr, tlsCfg)

	a.send(Command{T: cmdJoin, Room: "general"})
	a.waitFor(evJoined)
	b.send(Command{T: cmdJoin, Room: "general"})
	if ev := b.waitFor(evJoined); ev.Peers != 2 {
		t.Fatalf("room holds %d peers, want 2", ev.Peers)
	}

	// Reliable lane.
	a.send(Command{T: cmdMsg, Room: "general", Body: "live"})
	for _, c := range []*testClient{a, b} {
		if ev := c.waitFor(evMessage); ev.Body != "live" || ev.Lane != laneStream {
			t.Fatalf("stream lane: peer saw %q on %q", ev.Body, ev.Lane)
		}
	}

	// Unreliable lane, same room.
	a.sendDatagram(Command{T: cmdMsg, Room: "general", Body: "live-dgram"})
	for _, c := range []*testClient{a, b} {
		if ev := c.nextDatagram(); ev.Body != "live-dgram" || ev.Lane != laneDatagram {
			t.Fatalf("datagram lane: peer saw %q on %q", ev.Body, ev.Lane)
		}
	}
}

// TestDatagramBroadcastReachesRoom is the acceptance check for the unreliable
// lane: the same room rules, delivered as datagrams.
func TestDatagramBroadcastReachesRoom(t *testing.T) {
	addr, tlsCfg := startServer(t)

	a := dialClient(t, addr, tlsCfg)
	b := dialClient(t, addr, tlsCfg)

	// Join on the reliable lane and wait for the ack, so the server has
	// certainly processed both joins before any datagram is sent.
	a.send(Command{T: cmdJoin, Room: "general"})
	a.waitFor(evJoined)
	b.send(Command{T: cmdJoin, Room: "general"})
	b.waitFor(evJoined)

	a.sendDatagram(Command{T: cmdMsg, Room: "general", Body: "over datagrams"})

	for _, c := range []*testClient{a, b} {
		ev := c.nextDatagram()
		if ev.Body != "over datagrams" {
			t.Fatalf("peer saw body %q", ev.Body)
		}
		if ev.Lane != laneDatagram {
			t.Fatalf("event tagged lane %q, want %q", ev.Lane, laneDatagram)
		}
		if ev.Room != "general" {
			t.Fatalf("event tagged room %q", ev.Room)
		}
	}
}

// TestDatagramSpoofedRoomRejected proves the untrusted-claim rule applies to
// the unreliable lane too, and that the refusal comes back reliably.
func TestDatagramSpoofedRoomRejected(t *testing.T) {
	addr, tlsCfg := startServer(t)

	victim := dialClient(t, addr, tlsCfg)
	attacker := dialClient(t, addr, tlsCfg)

	victim.send(Command{T: cmdJoin, Room: "general"})
	victim.waitFor(evJoined)

	// attacker never joined "general".
	attacker.sendDatagram(Command{T: cmdMsg, Room: "general", Body: "injected"})
	if ev := attacker.waitFor(evError); ev.Error == "" {
		t.Fatal("spoofed room over datagrams did not produce an error")
	}

	// The victim must not have received it. Send a legitimate datagram and
	// check that is the first thing to arrive on its unreliable lane.
	victim.sendDatagram(Command{T: cmdMsg, Room: "general", Body: "legit"})
	if ev := victim.nextDatagram(); ev.Body != "legit" {
		t.Fatalf("victim received %q -- spoofed datagram leaked", ev.Body)
	}
}

// TestDatagramRejectsJoin pins the rule that membership changes stay on the
// reliable lane, where they cannot be silently dropped.
func TestDatagramRejectsJoin(t *testing.T) {
	addr, tlsCfg := startServer(t)

	a := dialClient(t, addr, tlsCfg)
	a.sendDatagram(Command{T: cmdJoin, Room: "general"})

	if ev := a.waitFor(evError); ev.Error == "" {
		t.Fatal("join over a datagram was not refused")
	}
	// And it must not have taken effect.
	a.send(Command{T: cmdMsg, Room: "general", Body: "should fail"})
	if ev := a.waitFor(evError); ev.Error == "" {
		t.Fatal("datagram join silently succeeded")
	}
}
