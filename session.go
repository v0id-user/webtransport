package main

import (
	"bufio"
	"context"
	"encoding/json"
	"log"
	"strings"
	"unicode/utf8"

	"github.com/quic-go/webtransport-go"
)

const (
	maxRoomLen    = 64
	maxBodyLen    = 4 << 10
	maxCommandLen = 8 << 10 // one control-stream line
)

// handleSession owns one browser session for its whole lifetime.
func handleSession(hub *Hub, sess *webtransport.Session) {
	defer sess.CloseWithError(0, "")
	ctx := sess.Context()

	// One long-lived server->client lane, opened up front so a broadcast never
	// has to wait for stream setup. It is never closed, so message boundaries
	// come from the 4-byte length prefix rather than from EOF.
	evt, err := sess.OpenUniStreamSync(ctx)
	if err != nil {
		log.Printf("webtransport: opening event stream: %v", err)
		return
	}
	peer := NewPeer(sess, evt)
	log.Printf("webtransport: %s connected from %s", peer.name, sess.RemoteAddr())

	// Runs on every exit path, including an abrupt disconnect, so a vanished
	// peer is never left filed under a room.
	defer func() {
		for _, room := range hub.LeaveAll(peer) {
			announce(hub, room, peer, cmdLeave)
		}
		log.Printf("webtransport: %s disconnected", peer.name)
	}()

	// Also forces the stream open, so the browser surfaces it on
	// incomingUnidirectionalStreams immediately instead of on first broadcast.
	peer.SendEvent(Event{T: evWelcome, Self: peer.name})

	// Both datagram loops are session-scoped, so they belong here and not in a
	// stream handler: running one per control stream would make concurrent
	// streams race for the same datagrams.
	go peer.pumpDatagrams(ctx)
	go handleDatagrams(ctx, hub, peer)

	for {
		stream, err := sess.AcceptStream(ctx)
		if err != nil {
			return
		}
		go handleControl(hub, peer, stream)
	}
}

// handleControl reads newline-delimited JSON commands from the client's
// control stream. The stream stays open for the life of the session.
func handleControl(hub *Hub, peer *Peer, stream *webtransport.Stream) {
	defer stream.Close()

	scanner := bufio.NewScanner(stream)
	scanner.Buffer(make([]byte, 0, 4<<10), maxCommandLen)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(strings.TrimSpace(string(line))) == 0 {
			continue
		}

		var cmd Command
		if err := json.Unmarshal(line, &cmd); err != nil {
			peer.SendEvent(Event{T: evError, Error: "malformed command: " + err.Error()})
			continue
		}
		dispatch(hub, peer, cmd)
	}
	if err := scanner.Err(); err != nil && stream.Context().Err() == nil {
		log.Printf("webtransport: %s: control stream: %v", peer.name, err)
	}
}

func dispatch(hub *Hub, peer *Peer, cmd Command) {
	room, ok := cleanRoom(cmd.Room)
	if !ok {
		peer.SendEvent(Event{T: evError, Error: "invalid room name"})
		return
	}

	switch cmd.T {
	case cmdJoin:
		joined, peers := hub.Join(room, peer)
		peer.SendEvent(Event{T: evJoined, Room: room, Peers: peers})
		if joined {
			announce(hub, room, peer, cmdJoin)
		}

	case cmdLeave:
		left, _ := hub.Leave(room, peer)
		peer.SendEvent(Event{T: evLeft, Room: room})
		if left {
			announce(hub, room, peer, cmdLeave)
		}

	case cmdMsg:
		if !utf8.ValidString(cmd.Body) {
			peer.SendEvent(Event{T: evError, Error: "body must be valid UTF-8"})
			return
		}
		if len(cmd.Body) > maxBodyLen {
			peer.SendEvent(Event{T: evError, Error: "body too long"})
			return
		}
		// cmd.Room is a claim, not a capability. Hub.Broadcast verifies this
		// peer is actually in the room before delivering anything.
		ev, err := json.Marshal(Event{T: evMessage, Room: room, From: peer.name, Body: cmd.Body, Lane: laneStream})
		if err != nil {
			return
		}
		if _, authorized := hub.Broadcast(room, ev, peer); !authorized {
			peer.SendEvent(Event{T: evError, Error: "not joined to room " + room})
		}

	default:
		peer.SendEvent(Event{T: evError, Error: "unknown command " + cmd.T})
	}
}

// announce tells the rest of a room that peer joined or left it.
func announce(hub *Hub, room string, peer *Peer, what string) {
	// Read the population after the membership change so the count is current.
	ev, err := json.Marshal(Event{T: evPresence, Room: room, From: peer.name, Body: what, Peers: hub.Count(room)})
	if err != nil {
		return
	}
	hub.BroadcastServer(room, ev)
}

// cleanRoom normalises and validates an untrusted room name.
func cleanRoom(room string) (string, bool) {
	room = strings.TrimSpace(room)
	if room == "" || len(room) > maxRoomLen || !utf8.ValidString(room) {
		return "", false
	}
	// Control characters would corrupt logs and the client's rendering.
	if strings.ContainsFunc(room, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		return "", false
	}
	return room, true
}

// handleDatagrams reads room messages off the unreliable lane. The payload is
// the same JSON Command the control stream carries, so both lanes speak one
// protocol -- they differ only in delivery guarantee.
//
// Only "msg" is accepted here. join and leave stay on the reliable stream: a
// dropped join would silently and invisibly desynchronise membership.
func handleDatagrams(ctx context.Context, hub *Hub, peer *Peer) {
	for {
		b, err := peer.sess.ReceiveDatagram(ctx)
		if err != nil {
			// Every exit from this loop is the session ending, one way or
			// another; handleSession logs that once. Checking ctx.Err() here
			// only races with cancellation and logs the teardown as a fault.
			return
		}

		var cmd Command
		if err := json.Unmarshal(b, &cmd); err != nil {
			// Errors go back on the reliable lane, where they cannot be lost.
			peer.SendEvent(Event{T: evError, Error: "malformed datagram: " + err.Error()})
			continue
		}
		if cmd.T != cmdMsg {
			peer.SendEvent(Event{T: evError, Error: "datagrams carry only " + cmdMsg + " commands"})
			continue
		}
		room, ok := cleanRoom(cmd.Room)
		if !ok {
			peer.SendEvent(Event{T: evError, Error: "invalid room name"})
			continue
		}
		if !utf8.ValidString(cmd.Body) || len(cmd.Body) > maxBodyLen {
			peer.SendEvent(Event{T: evError, Error: "invalid message body"})
			continue
		}

		// cmd.Room is a claim, not a capability -- the same check the reliable
		// lane applies.
		ev, err := json.Marshal(Event{T: evMessage, Room: room, From: peer.name, Body: cmd.Body, Lane: laneDatagram})
		if err != nil {
			continue
		}
		if _, authorized := hub.BroadcastDatagram(room, ev, peer); !authorized {
			peer.SendEvent(Event{T: evError, Error: "not joined to room " + room})
		}
	}
}
