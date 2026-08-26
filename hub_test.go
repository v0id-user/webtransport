package main

import (
	"sync"
	"testing"
)

// newTestPeer makes a Peer with no network attached. Only hub bookkeeping is
// exercised here, so evt is never touched.
func newTestPeer() *Peer {
	return &Peer{rooms: map[string]struct{}{}}
}

func TestJoinIsIdempotent(t *testing.T) {
	h := NewHub()
	p := newTestPeer()

	if joined, peers := h.Join("general", p); !joined || peers != 1 {
		t.Fatalf("first join = (%v, %d), want (true, 1)", joined, peers)
	}
	if joined, peers := h.Join("general", p); joined || peers != 1 {
		t.Fatalf("second join = (%v, %d), want (false, 1)", joined, peers)
	}
}

func TestBroadcastRejectsUnjoinedRoom(t *testing.T) {
	h := NewHub()
	member, outsider := newTestPeer(), newTestPeer()
	h.Join("general", member)

	// The room name in a message is an untrusted claim; a peer that never
	// joined must not be able to talk into the room.
	if _, authorized := h.Broadcast("general", []byte("x"), outsider); authorized {
		t.Fatal("broadcast from a non-member was authorized")
	}
	// Nor into a room that does not exist at all.
	if _, authorized := h.Broadcast("nonexistent", []byte("x"), outsider); authorized {
		t.Fatal("broadcast into an unknown room was authorized")
	}
}

func TestLeaveAllClearsEveryRoom(t *testing.T) {
	h := NewHub()
	p := newTestPeer()
	h.Join("a", p)
	h.Join("b", p)

	left := h.LeaveAll(p)
	if len(left) != 2 {
		t.Fatalf("LeaveAll returned %v, want 2 rooms", left)
	}
	if len(p.rooms) != 0 {
		t.Fatalf("peer still lists rooms %v", p.rooms)
	}
	// Empty rooms are dropped so the map cannot grow without bound.
	if len(h.rooms) != 0 {
		t.Fatalf("hub still holds rooms %v", h.rooms)
	}
}

func TestLeaveOfUnjoinedRoomIsNoop(t *testing.T) {
	h := NewHub()
	a, b := newTestPeer(), newTestPeer()
	h.Join("general", a)

	if left, peers := h.Leave("general", b); left || peers != 1 {
		t.Fatalf("Leave by non-member = (%v, %d), want (false, 1)", left, peers)
	}
}

// TestConcurrentMembership is here for `go test -race`: Hub.mu is the only lock
// guarding both the room map and every Peer.rooms set, so the race detector
// should find nothing even under heavy concurrent churn.
func TestConcurrentMembership(t *testing.T) {
	h := NewHub()
	peers := make([]*Peer, 16)
	for i := range peers {
		peers[i] = newTestPeer()
	}

	var wg sync.WaitGroup
	for _, p := range peers {
		wg.Add(1)
		go func(p *Peer) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				h.Join("general", p)
				h.Count("general")
				h.Leave("general", p)
				h.LeaveAll(p)
			}
		}(p)
	}
	wg.Wait()

	if len(h.rooms) != 0 {
		t.Fatalf("rooms left behind: %v", h.rooms)
	}
}
