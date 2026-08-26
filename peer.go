package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"log"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/webtransport-go"
)

// sendTimeout bounds how long a single frame may spend blocked on QUIC flow
// control. See Peer.Send for why an unbounded write is a problem.
const sendTimeout = 5 * time.Second

// datagramQueueLen is how many outbound datagrams may be waiting for one peer
// before further ones are dropped. See Peer.SendDatagram.
const datagramQueueLen = 32

var peerSeq atomic.Uint64

// Peer is one connected session plus the long-lived server->client lane used to
// push room traffic to it.
type Peer struct {
	sess *webtransport.Session
	name string

	// sendMu serialises writes to evt. Every broadcast to this peer runs on the
	// *sending* peer's goroutine, so without this two concurrent broadcasts
	// would interleave their bytes and desynchronise the length framing.
	sendMu sync.Mutex
	evt    *webtransport.SendStream
	dead   bool // set once a write fails; the framing can no longer be trusted

	// dgrams buffers outbound datagrams for pumpDatagrams. Nothing else may
	// write to it, and a full queue is dropped rather than waited on.
	dgrams chan []byte

	// rooms is the set of rooms this peer has joined. It is guarded by Hub.mu,
	// NOT by sendMu -- the hub is its sole owner. Never touch it outside a Hub
	// method.
	rooms map[string]struct{}
}

func NewPeer(sess *webtransport.Session, evt *webtransport.SendStream) *Peer {
	return &Peer{
		sess:   sess,
		name:   "peer-" + strconv.FormatUint(peerSeq.Add(1), 10),
		evt:    evt,
		dgrams: make(chan []byte, datagramQueueLen),
		rooms:  map[string]struct{}{},
	}
}

// Send writes one length-prefixed frame to the peer's event stream and reports
// whether it landed.
//
// This is the one place in the server that holds a lock across I/O, and it is
// deliberate: the frame header and body must reach the stream as an
// uninterrupted pair. The blast radius is one peer -- the hub lock is already
// released by the time Broadcast calls this -- and the write deadline caps how
// long a stalled reader can hold up whoever is broadcasting to it.
func (p *Peer) Send(msg []byte) bool {
	// The stream never closes, so EOF cannot delimit messages: every frame
	// carries its own 4-byte big-endian length. Build header and body as one
	// buffer so a single Write call carries the whole frame.
	frame := make([]byte, 4+len(msg))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(msg)))
	copy(frame[4:], msg)

	p.sendMu.Lock()
	defer p.sendMu.Unlock()

	if p.dead {
		return false
	}
	if err := p.evt.SetWriteDeadline(time.Now().Add(sendTimeout)); err != nil {
		p.killLocked(err)
		return false
	}
	if _, err := p.evt.Write(frame); err != nil {
		// A partial write leaves the reader mid-frame with no way to resync, so
		// this peer's stream is finished for good.
		p.killLocked(err)
		return false
	}
	return true
}

// SendEvent marshals v and sends it as one frame.
func (p *Peer) SendEvent(v any) bool {
	b, err := json.Marshal(v)
	if err != nil {
		log.Printf("webtransport: %s: encoding event: %v", p.name, err)
		return false
	}
	return p.Send(b)
}

// killLocked requires sendMu held.
func (p *Peer) killLocked(err error) {
	if p.dead {
		return
	}
	p.dead = true
	// A write that fails because the session is already gone is ordinary
	// teardown, not a fault; handleSession logs the disconnect once.
	if p.sess.Context().Err() != nil {
		return
	}
	log.Printf("webtransport: %s: event stream failed, dropping session: %v", p.name, err)
	// Tear the session down so handleSession unblocks and the deferred
	// LeaveAll runs, rather than leaving a peer that can never be reached.
	go p.sess.CloseWithError(0, "event stream failed")
}

// SendDatagram queues one datagram for this peer and reports whether it was
// accepted. It never blocks.
//
// quic-go's SendDatagram blocks once 32 frames are queued, so calling it
// directly from a fan-out loop would let one congested peer stall the
// broadcaster -- the exact head-of-line problem the unreliable lane exists to
// avoid. Handing off to pumpDatagrams keeps the broadcast non-blocking, and
// dropping on a full queue is the datagram contract rather than a failure:
// stale room traffic is worth less than a stalled sender.
func (p *Peer) SendDatagram(msg []byte) bool {
	select {
	case p.dgrams <- msg:
		return true
	default:
		return false
	}
}

// SendDatagramEvent marshals v and queues it as one datagram.
func (p *Peer) SendDatagramEvent(v any) bool {
	b, err := json.Marshal(v)
	if err != nil {
		log.Printf("webtransport: %s: encoding datagram event: %v", p.name, err)
		return false
	}
	return p.SendDatagram(b)
}

// pumpDatagrams drains the queue onto the session for the life of the session.
// It is the only caller of sess.SendDatagram, so the blocking Add above can
// only ever hold up this one goroutine.
func (p *Peer) pumpDatagrams(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-p.dgrams:
			if err := p.sess.SendDatagram(msg); err != nil {
				if ctx.Err() != nil {
					return
				}
				// Oversized or otherwise unsendable. Datagrams are lossy by
				// contract, so log and keep going rather than kill the session.
				log.Printf("webtransport: %s: sending datagram: %v", p.name, err)
			}
		}
	}
}
