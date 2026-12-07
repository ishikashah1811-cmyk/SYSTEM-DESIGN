package input

import (
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"
)

// fakeGame listens like the game does, on a free port.
func fakeGame(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// receive returns the next event the game gets, or fails after a second.
func receive(t *testing.T, game *net.UDPConn) Event {
	t.Helper()
	buf := make([]byte, 2048)
	game.SetReadDeadline(time.Now().Add(time.Second))
	n, err := game.Read(buf)
	if err != nil {
		t.Fatalf("the game got nothing: %v", err)
	}
	var e Event
	if err := json.Unmarshal(buf[:n], &e); err != nil {
		t.Fatalf("the game got %q: %v", buf[:n], err)
	}
	return e
}

func nothingMore(t *testing.T, game *net.UDPConn) {
	t.Helper()
	buf := make([]byte, 2048)
	game.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if n, err := game.Read(buf); err == nil {
		t.Fatalf("the game got %s, want nothing", buf[:n])
	}
}

func TestForwardsToTheGame(t *testing.T) {
	game := fakeGame(t)
	r := NewRelay(game.LocalAddr().String())
	defer r.Close()
	var csv strings.Builder
	r.SetLog(&csv)

	before := float64(time.Now().UnixMilli())
	r.Handle([]byte(`{"sid":"a","seq":1,"type":"keydown","key":"ArrowLeft","held":["ArrowLeft"],"clientTs":100.5}`))
	e := receive(t, game)
	if e.Type != "keydown" || e.Key != "ArrowLeft" || len(e.Held) != 1 || e.ClientTs != 100.5 {
		t.Fatalf("the game got %+v", e)
	}
	if e.ServerTs < before || e.ServerTs > before+1000 {
		t.Fatalf("serverTs %.1f, want about %.0f", e.ServerTs, before)
	}

	// A keyup that lets go of the last key: held must arrive as [], not null,
	// or the game would not know the key was released.
	r.Handle([]byte(`{"sid":"a","seq":2,"type":"keyup","key":"ArrowLeft","held":[],"clientTs":180}`))
	if e := receive(t, game); e.Held == nil || len(e.Held) != 0 {
		t.Fatalf("held = %#v, want []", e.Held)
	}

	// Mouse fields go through.
	r.Handle([]byte(`{"sid":"a","seq":3,"type":"mousedown","x":0.25,"y":0.5,"button":0,"held":[],"clientTs":200}`))
	if e := receive(t, game); e.X == nil || *e.X != 0.25 || e.Button == nil || *e.Button != 0 {
		t.Fatalf("the game got %+v", e)
	}

	// The flap count goes through, 0 included: the game uses it to make up
	// for lost presses.
	r.Handle([]byte(`{"sid":"a","seq":4,"type":"keydown","key":"Space","held":["Space"],"flaps":0,"clientTs":220}`))
	if e := receive(t, game); e.Flaps == nil || *e.Flaps != 0 {
		t.Fatalf("flaps = %v, want 0", e.Flaps)
	}
	r.Handle([]byte(`{"sid":"a","seq":5,"type":"keyup","key":"Space","held":[],"flaps":7,"clientTs":240}`))
	if e := receive(t, game); e.Flaps == nil || *e.Flaps != 7 {
		t.Fatalf("flaps = %v, want 7", e.Flaps)
	}

	if got := strings.Count(csv.String(), "\n"); got != 6 {
		t.Fatalf("%d CSV lines, want a header and 5 events:\n%s", got, csv.String())
	}
	if !strings.Contains(csv.String(), "a,1,keydown,ArrowLeft,100.5,") {
		t.Fatalf("CSV:\n%s", csv.String())
	}
}

// Events can arrive out of order on the input channel. An old one must not
// reach the game: its "held" would undo a newer one.
func TestDropsOldEvents(t *testing.T) {
	game := fakeGame(t)
	r := NewRelay(game.LocalAddr().String())
	defer r.Close()

	r.Handle([]byte(`{"sid":"a","seq":5,"type":"keyup","key":"KeyD","held":[]}`))
	receive(t, game)
	r.Handle([]byte(`{"sid":"a","seq":4,"type":"keydown","key":"KeyD","held":["KeyD"]}`)) // late
	nothingMore(t, game)

	// A reloaded page starts again from seq 1, with a new sid.
	r.Handle([]byte(`{"sid":"b","seq":1,"type":"keydown","key":"KeyW","held":["KeyW"]}`))
	if e := receive(t, game); e.SID != "b" {
		t.Fatalf("the game got %+v", e)
	}

	r.Handle([]byte(`not json`))
	r.Handle([]byte(`{"hello":"world"}`))
	nothingMore(t, game)

	want := Stats{Received: 3, Forwarded: 2, Stale: 1, Bad: 2}
	if got := r.Stats(); got != want {
		t.Fatalf("stats %+v, want %+v", got, want)
	}
}

func TestGameNotRunning(t *testing.T) {
	game := fakeGame(t)
	addr := game.LocalAddr().String()
	game.Close() // nothing listens there now
	r := NewRelay(addr)
	defer r.Close()
	for i := 1; i <= 5; i++ {
		r.Handle([]byte(`{"sid":"a","seq":` + string(rune('0'+i)) + `,"type":"state","held":[]}`))
		time.Sleep(10 * time.Millisecond)
	}
	// Linux and Windows report the closed port on a later send.
	if s := r.Stats(); s.Received != 5 || s.Forwarded+s.SendErrors != 5 {
		t.Fatalf("stats %+v", s)
	}
}
