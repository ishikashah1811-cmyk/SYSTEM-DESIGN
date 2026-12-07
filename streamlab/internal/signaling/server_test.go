package signaling

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/input"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/media"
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
	video     chan *rtp.Packet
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
		video:     make(chan *rtp.Packet, 100),
	}
	pc.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		if s == webrtc.PeerConnectionStateConnected {
			close(b.connected)
		}
	})
	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		dc.OnOpen(func() { b.channels[dc.Label()] <- dc })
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
