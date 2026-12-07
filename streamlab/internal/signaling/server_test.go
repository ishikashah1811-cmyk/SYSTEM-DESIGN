package signaling

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/abr"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/encoder"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/input"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/media"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/netsim"
)

// TestBrowserConnects plays the browser with a Pion PeerConnection: it
// connects to /ws, answers the server's offer, and must then reach ICE
// "connected", see both DataChannels open with the right settings, and
// receive the video ffmpeg would send.
func TestBrowserConnects(t *testing.T) {
	pipe, srv, ts := start(t, nil)

	b := dial(t, ts)
	select {
	case <-b.connected:
	case <-time.After(10 * time.Second):
		t.Fatal("ICE did not reach connected")
	}
	for _, label := range []string{"input", "control"} {
		select {
		case dc := <-b.channels[label]:
			t.Logf("%q open: ordered=%v maxRetransmits=%v", label, dc.Ordered(), deref(dc.MaxRetransmits()))
			if label == "input" && (dc.Ordered() || dc.MaxRetransmits() == nil || *dc.MaxRetransmits() != 0) {
				t.Errorf("input channel must be unordered with no retransmits")
			}
			if label == "control" && (!dc.Ordered() || dc.MaxRetransmits() != nil) {
				t.Errorf("control channel must be reliable")
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%q channel did not open", label)
		}
	}
	if n := srv.Sessions(); n != 1 {
		t.Fatalf("%d sessions, want 1", n)
	}

	// ffmpeg's part: send video to the pipeline's port.
	stop := sendVideo(t, pipe.Port())
	defer stop()
	select {
	case pkt := <-b.video:
		t.Logf("video arrives: %d-byte payload", len(pkt.Payload))
	case <-time.After(5 * time.Second):
		t.Fatal("no video reached the browser")
	}

	// The browser leaves: the server must close its side.
	b.ws.Close()
	waitFor(t, "the session to end", func() bool { return srv.Sessions() == 0 })
}

func TestTwoBrowsers(t *testing.T) {
	pipe, srv, ts := start(t, nil)
	a, b := dial(t, ts), dial(t, ts)
	stop := sendVideo(t, pipe.Port())
	defer stop()
	for name, br := range map[string]*browser{"first": a, "second": b} {
		select {
		case <-br.video:
		case <-time.After(10 * time.Second):
			t.Fatalf("the %s browser got no video", name)
		}
	}
	if n := srv.Sessions(); n != 2 {
		t.Fatalf("%d sessions, want 2", n)
	}
	srv.Close()
	waitFor(t, "Close to end both sessions", func() bool { return srv.Sessions() == 0 })
}

// TestInputReachesTheGame sends a key press on the browser's input channel
// and checks that the game's UDP port gets it.
func TestInputReachesTheGame(t *testing.T) {
	game, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer game.Close()
	relay := input.NewRelay(game.LocalAddr().String())
	defer relay.Close()
	_, _, ts := start(t, relay)

	b := dial(t, ts)
	var dc *webrtc.DataChannel
	select {
	case dc = <-b.channels["input"]:
	case <-time.After(10 * time.Second):
		t.Fatal("the input channel did not open")
	}
	if err := dc.SendText(`{"sid":"t","seq":1,"type":"keydown","key":"KeyP","held":["KeyP"],"clientTs":1}`); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2048)
	game.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := game.Read(buf)
	if err != nil {
		t.Fatalf("the game got nothing: %v", err)
	}
	var e input.Event
	if err := json.Unmarshal(buf[:n], &e); err != nil || e.Key != "KeyP" || e.ServerTs == 0 {
		t.Fatalf("the game got %s (%v)", buf[:n], err)
	}
	t.Logf("the game got %s", buf[:n])
}

// TestABRSwitchesTier runs the whole adaptive loop with the real ffmpeg:
// the browser reports heavy loss, the controller steps the encoder down two
// tiers, the browser is told, and the video carries on.
func TestABRSwitchesTier(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg is not installed")
	}
	pipe := media.NewPipeline(0)
	if err := pipe.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pipe.Close)
	enc := encoder.NewManager(encoder.Config{
		Source: encoder.SourceTest,
		Codec:  "libx264",
		Output: fmt.Sprintf("rtp://127.0.0.1:%d", pipe.Port()),
		Log:    io.Discard,
	})
	start, _ := encoder.TierByName("T3")
	if err := enc.Start(start); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(enc.Stop)
	ctrl := abr.NewController(enc, abr.Mode{Adaptive: true})
	srv := NewServer(Config{WebDir: t.TempDir(), LoopbackOnly: true}, pipe, nil, ctrl)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() { srv.Close(); ts.Close() })

	b := dial(t, ts)
	var control *webrtc.DataChannel
	select {
	case control = <-b.channels["control"]:
	case <-time.After(10 * time.Second):
		t.Fatal("the control channel did not open")
	}
	if m := nextTier(t, b); m.Name != "T3" || m.Mode != "adaptive" || m.Width != 1280 {
		t.Fatalf("first tier message %+v, want T3", m)
	}
	for range abr.Window {
		control.SendText(`{"type":"stats","rtt":3,"loss":15,"kbps":3000,"fps":60,"w":1280,"h":720,"freezes":0}`)
	}
	m := nextTier(t, b)
	if m.Name != "T1" || m.Width != 640 || !strings.Contains(m.Reason, "loss 15.0% > 10%") {
		t.Fatalf("tier message %+v, want T1 after heavy loss", m)
	}
	if got := enc.CurrentTier().Name; got != "T1" {
		t.Fatalf("encoder at %s, want T1", got)
	}
	// The video carries on from the new ffmpeg.
	before := pipe.Stats().Streams
	waitFor(t, "the new ffmpeg's video", func() bool { return pipe.Stats().Streams > before })
	drainVideo(b)
	select {
	case <-b.video:
	case <-time.After(5 * time.Second):
		t.Fatal("no video after the switch")
	}
	t.Logf("switched: %s (%s)", m.Name, m.Reason)
}

func nextTier(t *testing.T, b *browser) tierMessage {
	t.Helper()
	select {
	case raw := <-b.control:
		var m tierMessage
		if err := json.Unmarshal(raw, &m); err != nil || m.Type != "tier" {
			t.Fatalf("control message %s (%v)", raw, err)
		}
		return m
	case <-time.After(10 * time.Second):
		t.Fatal("no tier message")
	}
	panic("unreachable")
}

func drainVideo(b *browser) {
	for {
		select {
		case <-b.video:
		default:
			return
		}
	}
}

// TestICEPort checks every browser's WebRTC traffic uses the one UDP port,
// which Clumsy can then filter on.
func TestICEPort(t *testing.T) {
	port := freePort(t)
	pipe := media.NewPipeline(0)
	if err := pipe.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pipe.Close)
	srv := NewServer(Config{WebDir: t.TempDir(), LoopbackOnly: true, ICEPort: port}, pipe, nil, nil)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() { srv.Close(); ts.Close() })

	a, b := dial(t, ts), dial(t, ts)
	for _, br := range []*browser{a, b} {
		select {
		case <-br.connected:
		case <-time.After(10 * time.Second):
			t.Fatal("ICE did not reach connected")
		}
	}
	// The candidates come after the offer (trickle ICE); the server's own
	// side of the connection is what matters, so check the selected pair.
	srv.mu.Lock()
	defer srv.mu.Unlock()
	for sess := range srv.sessions {
		pair, err := sess.pc.SCTP().Transport().ICETransport().GetSelectedCandidatePair()
		if err != nil || pair == nil {
			t.Fatalf("no selected pair: %v", err)
		}
		if int(pair.Local.Port) != port {
			t.Fatalf("server side uses port %d, want %d", pair.Local.Port, port)
		}
	}
}

// TestNetSimShutsDown: with the simulated network on, a browser that leaves
// and the server itself must close promptly. They once hung for ever,
// because netsim also wrapped the socket of mDNS (WebRTC's lookups of
// ".local" names), which cannot read through a wrapper.
func TestNetSimShutsDown(t *testing.T) {
	sim, err := netsim.New(netsim.Config{})
	if err != nil {
		t.Fatal(err)
	}
	pipe := media.NewPipeline(0)
	if err := pipe.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pipe.Close)
	srv := NewServer(Config{WebDir: t.TempDir(), LoopbackOnly: true, ICEPort: freePort(t), NetSim: sim}, pipe, nil, nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	b := dial(t, ts)
	select {
	case <-b.connected:
	case <-time.After(10 * time.Second):
		t.Fatal("ICE did not reach connected")
	}
	b.ws.Close()
	waitFor(t, "the session to end", func() bool { return srv.Sessions() == 0 })
	closed := make(chan struct{})
	go func() { srv.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not close within 5s")
	}
}

func TestServesTheClient(t *testing.T) {
	_, _, ts := start(t, nil)
	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), "<video") {
		t.Fatalf("GET / = %d, without a <video>:\n%s", resp.StatusCode, body)
	}
}

// freePort returns a UDP port that is free now.
func freePort(t *testing.T) int {
	t.Helper()
	probe, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	return probe.LocalAddr().(*net.UDPAddr).Port
}

// start runs a pipeline on a free port and a server for it, serving a
// copy of the web folder.
func start(t *testing.T, relay *input.Relay) (*media.Pipeline, *Server, *httptest.Server) {
	t.Helper()
	pipe := media.NewPipeline(0)
	if err := pipe.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pipe.Close)
	web := t.TempDir()
	os.WriteFile(filepath.Join(web, "index.html"), []byte("<video></video>"), 0o644)
	srv := NewServer(Config{WebDir: web, LoopbackOnly: true}, pipe, relay, nil)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() { srv.Close(); ts.Close() })
	return pipe, srv, ts
}

// browser is a Pion PeerConnection that does what web/app.js does.
type browser struct {
	ws        *websocket.Conn
	connected chan struct{}
	channels  map[string]chan *webrtc.DataChannel
	control   chan []byte // messages from the server on "control"
	video     chan *rtp.Packet
	offer     chan string // the server's offer SDP
}

func dial(t *testing.T, ts *httptest.Server) *browser {
	t.Helper()
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close() })

	var se webrtc.SettingEngine
	se.SetIncludeLoopbackCandidate(true)
	se.SetIPFilter(func(ip net.IP) bool { return ip.IsLoopback() })
	pc, err := webrtc.NewAPI(webrtc.WithSettingEngine(se)).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })

	b := &browser{
		ws:        ws,
		connected: make(chan struct{}),
		channels:  map[string]chan *webrtc.DataChannel{"input": make(chan *webrtc.DataChannel, 1), "control": make(chan *webrtc.DataChannel, 1)},
		control:   make(chan []byte, 100),
		video:     make(chan *rtp.Packet, 100),
		offer:     make(chan string, 1),
	}
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		if s == webrtc.PeerConnectionStateConnected {
			close(b.connected)
		}
	})
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		dc.OnOpen(func() { b.channels[dc.Label()] <- dc })
		if dc.Label() == "control" {
			dc.OnMessage(func(m webrtc.DataChannelMessage) {
				if !m.IsString {
					panic("a binary message on control: browsers get it as an ArrayBuffer, not text")
				}
				b.control <- m.Data
			})
		}
	})
	pc.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		for {
			pkt, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			select {
			case b.video <- pkt:
			default:
			}
		}
	})

	var mu = make(chan struct{}, 1) // one WebSocket writer at a time
	send := func(m message) {
		mu <- struct{}{}
		ws.WriteJSON(m)
		<-mu
	}
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c != nil {
			init := c.ToJSON()
			send(message{Type: "candidate", Candidate: &init})
		}
	})
	go func() {
		for {
			var m message
			if err := ws.ReadJSON(&m); err != nil {
				return
			}
			switch m.Type {
			case "offer":
				b.offer <- m.SDP
				if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: m.SDP}); err != nil {
					t.Errorf("setting the offer: %v", err)
					return
				}
				answer, err := pc.CreateAnswer(nil)
				if err != nil {
					t.Errorf("creating the answer: %v", err)
					return
				}
				pc.SetLocalDescription(answer)
				send(message{Type: "answer", SDP: answer.SDP})
			case "candidate":
				if err := pc.AddICECandidate(*m.Candidate); err != nil {
					t.Errorf("adding a candidate: %v", err)
				}
			}
		}
	}()
	return b
}

// sendVideo sends fake H.264 RTP to port, as ffmpeg would, until stopped.
func sendVideo(t *testing.T, port int) (stop func()) {
	t.Helper()
	conn, err := net.DialUDP("udp", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer conn.Close()
		for seq := uint16(0); ; seq++ {
			pkt := rtp.Packet{
				Header:  rtp.Header{Version: 2, PayloadType: 96, SequenceNumber: seq, Timestamp: uint32(seq) * 3000, SSRC: 1234, Marker: true},
				Payload: []byte{0x65, 0x88, 0x84, 0x00}, // a keyframe slice
			}
			b, _ := pkt.Marshal()
			conn.Write(b)
			select {
			case <-done:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	return func() { close(done) }
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func deref(p *uint16) any {
	if p == nil {
		return nil
	}
	return *p
}
