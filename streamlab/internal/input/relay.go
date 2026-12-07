// Package input forwards the browser's keyboard and mouse to the game: it
// reads input events from the "input" DataChannel and sends them to the game
// over local UDP (127.0.0.1:9000).
//
// The channel is unordered and never resends, because late input is useless.
// So events can arrive out of order, or not at all. Two things make that
// safe:
//   - every event carries the full set of keys held down after it ("held"),
//     and the browser repeats it every 100ms while keys are held, so a lost
//     keyup is fixed by the next event;
//   - the relay drops an event older than one it already forwarded, so an
//     old "held" never overwrites a newer one.
package input

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"sync"
	"time"
)

// Event is one input event, as the browser sends it (JSON):
//
//	{"sid":"k3j2x9","seq":42,"type":"keydown","key":"Space","held":["Space"],"flaps":7,"clientTs":5123.4}
//
// The relay adds serverTs and sends the same JSON on to the game.
type Event struct {
	SID  string `json:"sid"`  // random, one per page load
	Seq  uint64 `json:"seq"`  // 1, 2, 3, ... within a page load
	Type string `json:"type"` // keydown, keyup, state (the held keys, repeated), mousemove, mousedown, mouseup

	Key    string   `json:"key,omitempty"`    // KeyboardEvent.code, such as "ArrowLeft", "KeyW", "KeyP"
	Held   []string `json:"held"`             // every key held down after this event; null if not known
	X      *float64 `json:"x,omitempty"`      // mouse position, 0 to 1 across the video
	Y      *float64 `json:"y,omitempty"`      // mouse position, 0 to 1 down the video
	Button *int     `json:"button,omitempty"` // mouse button, 0 is the left one
	Flaps  *int64   `json:"flaps,omitempty"`  // flaps so far in this page load; a lost press is made up by the next event

	ClientTs float64 `json:"clientTs"`           // performance.now() in the browser, in ms
	ServerTs float64 `json:"serverTs,omitempty"` // when the relay got it: Unix time in ms
}

// Stats counts what a Relay has handled.
type Stats struct {
	Received   int // events that arrived
	Forwarded  int // sent on to the game
	Stale      int // dropped: older than an event already forwarded
	Bad        int // dropped: not an input event
	SendErrors int // could not be sent: the game is not running
}

// Relay forwards input events to the game.
type Relay struct {
	conn *net.UDPConn

	mu     sync.Mutex
	newest map[string]uint64 // the newest seq forwarded, per page load
	stats  Stats
	warned time.Time // when the last "cannot reach the game" was logged
	log    io.Writer // one CSV line per event, if set
}

// warnEvery is how often the relay says it cannot reach the game. A UDP
// send to a closed port only fails now and then (the error from one send is
// reported on a later one), so this is not logged per event.
const warnEvery = 10 * time.Second

// NewRelay returns a Relay that sends events to the game at gameAddr, such
// as "127.0.0.1:9000". The game does not need to be running yet.
func NewRelay(gameAddr string) *Relay {
	r := &Relay{newest: map[string]uint64{}}
	addr, err := net.ResolveUDPAddr("udp", gameAddr)
	if err == nil {
		r.conn, err = net.DialUDP("udp", nil, addr)
	}
	if err != nil {
		log.Printf("input: cannot send to the game at %q: %v", gameAddr, err)
	}
	return r
}

// SetLog makes the relay write one CSV line per event to w, for analysis:
// when each event arrived, and what happened to it.
func (r *Relay) SetLog(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = w
	fmt.Fprintln(w, "sid,seq,type,key,client_ms,server_ms,result")
}

// Handle forwards one message from the input channel to the game.
func (r *Relay) Handle(msg []byte) {
	now := time.Now()
	var e Event
	if err := json.Unmarshal(msg, &e); err != nil || e.Type == "" || e.Seq == 0 {
		r.mu.Lock()
		r.stats.Bad++
		r.mu.Unlock()
		return
	}
	e.ServerTs = float64(now.UnixMicro()) / 1000

	r.mu.Lock()
	r.stats.Received++
	if e.Seq <= r.newest[e.SID] {
		r.stats.Stale++
		r.record(e, "stale")
		r.mu.Unlock()
		return
	}
	r.newest[e.SID] = e.Seq
	r.mu.Unlock()

	err := r.send(e)

	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.stats.SendErrors++
		r.record(e, "send_error")
		if now.Sub(r.warned) > warnEvery {
			log.Printf("input: cannot reach the game (is it running?): %v", err)
			r.warned = now
		}
		return
	}
	r.stats.Forwarded++
	r.record(e, "forwarded")
}

func (r *Relay) send(e Event) error {
	if r.conn == nil {
		return fmt.Errorf("no game address")
	}
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	_, err = r.conn.Write(b)
	return err
}

// record writes e's CSV line. r.mu must be held.
func (r *Relay) record(e Event, result string) {
	if r.log == nil {
		return
	}
	fmt.Fprintf(r.log, "%s,%d,%s,%s,%s,%s,%s\n", e.SID, e.Seq, e.Type, e.Key,
		strconv.FormatFloat(e.ClientTs, 'f', 1, 64), strconv.FormatFloat(e.ServerTs, 'f', 1, 64), result)
}

// Stats returns what the Relay has handled so far.
func (r *Relay) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats
}

// Close stops sending.
func (r *Relay) Close() {
	if r.conn != nil {
		r.conn.Close()
	}
}
