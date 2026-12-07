// Package abr picks the quality tier from the network stats the browser
// reports on the "control" DataChannel, and switches the encoder to it.
//
// It is built in M7 (day 3). For now Controller is empty, so the signaling
// server can already take one, as its interface says.
package abr

// Controller decides the quality tier.
type Controller struct{}
