package main

import "sync"

// Hub is the single source of truth for room membership. One instance is
// created in main and shared by every session, so all peers see the same rooms.
//
// Hub.mu guards both `rooms` and every Peer.rooms set. Making the hub the sole
// owner of a peer's joined set means there is no second lock to order against
// this one, so no lock-ordering deadlock is possible, and a peer's membership
// can never disagree with the room it is filed under.
type Hub struct {
	mu    sync.RWMutex
	rooms map[string]map[*Peer]struct{}
}

func NewHub() *Hub {
	return &Hub{rooms: map[string]map[*Peer]struct{}{}}
}

// Join adds p to room. It reports whether this changed anything, so a repeated
// join does not announce the peer twice, and the new room population.
func (h *Hub) Join(room string, p *Peer) (joined bool, peers int) {
	h.mu.Lock()
	defer h.mu.Unlock()

	members := h.rooms[room]
	if members == nil {
		members = map[*Peer]struct{}{}
		h.rooms[room] = members
	}
	if _, already := members[p]; already {
		return false, len(members)
	}
	members[p] = struct{}{}
	p.rooms[room] = struct{}{}
	return true, len(members)
}

// Leave removes p from room, reporting whether it was a member and the
// remaining population.
func (h *Hub) Leave(room string, p *Peer) (left bool, peers int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.leaveLocked(room, p)
}

// LeaveAll removes p from every room it joined. Session teardown defers this,
// so an abrupt disconnect cannot strand a dead peer in a room.
func (h *Hub) LeaveAll(p *Peer) []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	left := make([]string, 0, len(p.rooms))
	for room := range p.rooms {
		if ok, _ := h.leaveLocked(room, p); ok {
			left = append(left, room)
		}
	}
	return left
}

// leaveLocked requires h.mu held for writing.
func (h *Hub) leaveLocked(room string, p *Peer) (left bool, peers int) {
	members := h.rooms[room]
	if _, ok := members[p]; !ok {
		return false, len(members)
	}
	delete(members, p)
	delete(p.rooms, room)
	// Drop empty rooms so the map does not grow without bound.
	if len(members) == 0 {
		delete(h.rooms, room)
	}
	return true, len(members)
}

// Broadcast delivers msg to every member of room over the reliable event
// stream, including `from`, so the sender's own window shows what it sent.
func (h *Hub) Broadcast(room string, msg []byte, from *Peer) (delivered int, authorized bool) {
	return h.fanOut(room, from, func(p *Peer) bool { return p.Send(msg) })
}

// BroadcastDatagram is Broadcast over the unreliable lane. Same rooms, same
// membership rule; delivery is best-effort and a congested peer is skipped.
func (h *Hub) BroadcastDatagram(room string, msg []byte, from *Peer) (delivered int, authorized bool) {
	return h.fanOut(room, from, func(p *Peer) bool { return p.SendDatagram(msg) })
}

// fanOut verifies membership and delivers to every peer in room via deliver.
//
// The room named by a client is an untrusted claim, so membership is verified
// here rather than being taken on faith. Checking membership and copying the
// recipient list happen under the same RLock, which makes the check atomic with
// the send list -- a peer that leaves in between cannot slip a message out.
//
// The lock is released before any delivery. That is the point: the reliable
// lane writes to a QUIC stream and can block on flow control, and holding the
// hub lock across that would let one stalled client freeze every join, leave
// and broadcast in the process.
func (h *Hub) fanOut(room string, from *Peer, deliver func(*Peer) bool) (delivered int, authorized bool) {
	h.mu.RLock()
	members := h.rooms[room]
	if _, ok := members[from]; !ok {
		h.mu.RUnlock()
		return 0, false
	}
	peers := make([]*Peer, 0, len(members))
	for p := range members {
		peers = append(peers, p)
	}
	h.mu.RUnlock() // released BEFORE any I/O -- see doc comment.

	for _, p := range peers {
		if deliver(p) {
			delivered++
		}
	}
	return delivered, true
}

// BroadcastServer is Broadcast without the membership check, for notices the
// server itself originates (presence updates about a peer that just left).
func (h *Hub) BroadcastServer(room string, msg []byte) {
	h.mu.RLock()
	peers := make([]*Peer, 0, len(h.rooms[room]))
	for p := range h.rooms[room] {
		peers = append(peers, p)
	}
	h.mu.RUnlock() // released BEFORE any I/O.

	for _, p := range peers {
		p.Send(msg)
	}
}

// Count reports how many peers are currently in room.
func (h *Hub) Count(room string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.rooms[room])
}
