package main

// Wire protocol.
//
// Client -> server travels on one long-lived bidirectional "control" stream as
// newline-delimited JSON. Server -> client travels on one long-lived
// unidirectional "event" stream, each event a JSON object in its own
// length-prefixed frame (see Peer.Send).
//
// The same Command and Event JSON also travels as WebTransport datagrams, one
// object per datagram. Rooms work identically on both lanes; only the delivery
// guarantee differs. Datagrams carry "msg" alone -- join and leave must not be
// droppable -- and errors always come back on the reliable lane.

// Command is one line the client sends on the control stream.
type Command struct {
	T    string `json:"t"`    // "join" | "leave" | "msg"
	Room string `json:"room"` // untrusted: always checked against the hub
	Body string `json:"body"` // "msg" only
}

// Event is one frame the server pushes on the event stream. Fields are omitted
// when empty so each event carries only what its type needs.
type Event struct {
	T     string `json:"t"`
	Room  string `json:"room,omitempty"`
	From  string `json:"from,omitempty"`
	Body  string `json:"body,omitempty"`
	Peers int    `json:"peers,omitempty"`
	Lane  string `json:"lane,omitempty"` // "stream" | "datagram", on evMessage
	Self  string `json:"self,omitempty"`
	Error string `json:"error,omitempty"`
}

// Event types pushed to the client.
const (
	evWelcome  = "welcome"  // first frame; carries the peer's own name
	evJoined   = "joined"   // ack: you are now in Room, which holds Peers
	evLeft     = "left"     // ack: you are out of Room
	evPresence = "presence" // someone else joined or left Room
	evMessage  = "msg"      // room traffic
	evError    = "error"    // your last command was rejected
)

// Lanes a room message can travel on. Both carry the same payload; they differ
// only in delivery guarantee.
const (
	laneStream   = "stream"   // reliable, ordered, never dropped
	laneDatagram = "datagram" // unreliable, unordered, dropped when congested
)

// Command types accepted from the client.
const (
	cmdJoin  = "join"
	cmdLeave = "leave"
	cmdMsg   = "msg"
)
