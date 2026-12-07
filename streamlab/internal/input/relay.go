// Package input forwards the browser's keyboard and mouse to the game: it
// reads input events from the "input" DataChannel and sends them to the game
// over local UDP (127.0.0.1:9000).
//
// It is built in M4 (day 2). For now Relay is empty, so the signaling server
// can already take one, as its interface says.
package input

// Relay forwards input events to the game.
type Relay struct{}
