// Package signaling connects browsers to the stream. It serves the browser
// client (the web/ folder) and a WebSocket at /ws. Over the WebSocket the
// server and the browser exchange what WebRTC needs to connect: an offer, an
// answer and ICE candidates (the addresses each side can be reached at).
//
// Each browser gets its own PeerConnection with the video track from the
// media pipeline and two DataChannels: "input" (unordered, no
// retransmissions: old input is useless) and "control" (reliable). On
// "control" the browser sends its stats every second, which go to the ABR
// controller, and the server tells the browser the current tier.
package signaling

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/pion/ice/v4"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/abr"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/encoder"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/input"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/media"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/netsim"
)

// Config says where the server listens. The zero value of every field means
// its default.
type Config struct {
	Addr   string // the page and /ws; default "127.0.0.1:8080", this machine only
	WebDir string // the browser client's files; default "web"

	// ICEPort is the one UDP port all WebRTC traffic uses, for every
	// browser, so a network impairment tool (Clumsy) can filter on it. 0
	// picks free ports, a different one each time.
	ICEPort int

	// NetSim, if set, makes the server's WebRTC socket drop, delay and
	// pace packets like a bad network, changeable while running at /netsim
	// (for testing, and for bench/run_benchmark.py --netsim; the main tool
	// is Clumsy).
	NetSim *netsim.Net

	// BenchDir is where benchmark results are saved; default "bench/results".
	BenchDir string

	// LoopbackOnly makes WebRTC use only 127.0.0.1. Tests use it, so they
	// need no network and cause no firewall prompts.
	LoopbackOnly bool
}

func (c Config) withDefaults() Config {
	if c.Addr == "" {
		c.Addr = "127.0.0.1:8080"
	}
	if c.WebDir == "" {
		c.WebDir = "web"
	}
	if c.BenchDir == "" {
		c.BenchDir = filepath.Join("bench", "results")
	}
	return c
}

// Server serves the browser client and connects each browser to the stream.
type Server struct {
	cfg   Config
	media *media.Pipeline
	input *input.Relay    // gets the "input" channel's messages
	abr   *abr.Controller // gets the "control" channel's stats
	api   *webrtc.API
	udp   io.Closer // the ICEPort socket, if any

	upgrader websocket.Upgrader

	mu       sync.Mutex
	sessions map[*session]bool
	http     *http.Server
}

// NewServer returns a Server that sends the video of m to each browser. input
// and abr may be nil.
func NewServer(cfg Config, m *media.Pipeline, input *input.Relay, abr *abr.Controller) *Server {
	cfg = cfg.withDefaults()
	s := &Server{
		cfg:      cfg,
		media:    m,
		input:    input,
		abr:      abr,
		sessions: map[*session]bool{},
	}
	s.api, s.udp = newAPI(m.Track().Codec(), cfg)
	if abr != nil {
		abr.OnTierChange(func(t encoder.Tier, reason string) { s.broadcast(s.tierMessage(t, reason)) })
	}
	return s
}

// newAPI sets up WebRTC to send one H.264 format, the one ffmpeg makes, with
// the usual extras: NACK (the browser asks again for lost packets), PLI (it
// asks for a keyframe), and RTCP reports, which give the browser its RTT and
// loss numbers.
func newAPI(codec webrtc.RTPCodecCapability, cfg Config) (*webrtc.API, io.Closer) {
	m := &webrtc.MediaEngine{}
	if err := m.RegisterCodec(webrtc.RTPCodecParameters{RTPCodecCapability: codec, PayloadType: 96}, webrtc.RTPCodecTypeVideo); err != nil {
		panic(err) // only happens for an invalid codec, which this is not
	}
	ir := &interceptor.Registry{}
	if err := webrtc.RegisterDefaultInterceptors(m, ir); err != nil {
		panic(err)
	}
	var se webrtc.SettingEngine
	se.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	loopback := func(ip net.IP) bool { return ip.IsLoopback() }
	if cfg.LoopbackOnly {
		se.SetIncludeLoopbackCandidate(true)
		se.SetIPFilter(loopback)
	}
	if cfg.NetSim != nil {
		se.SetNet(cfg.NetSim)
		log.Printf("signaling: simulating a bad network: %s (change it at /netsim)", cfg.NetSim.Get())
	}
	var udp io.Closer
	if cfg.ICEPort > 0 {
		opts := []ice.UDPMuxFromPortOption{ice.UDPMuxFromPortWithNetworks(ice.NetworkTypeUDP4)}
		if cfg.NetSim != nil {
			opts = append(opts, ice.UDPMuxFromPortWithNet(cfg.NetSim))
		}
		if cfg.LoopbackOnly {
			opts = append(opts, ice.UDPMuxFromPortWithLoopback(), ice.UDPMuxFromPortWithIPFilter(loopback))
		}
		mux, err := ice.NewMultiUDPMuxFromPort(cfg.ICEPort, opts...)
		if err != nil {
			log.Printf("signaling: cannot use UDP port %d for WebRTC (%v); using free ports instead, so a Clumsy filter on port %d will not match",
				cfg.ICEPort, err, cfg.ICEPort)
		} else {
			se.SetICEUDPMux(mux)
			udp = mux
		}
	}
	return webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithInterceptorRegistry(ir), webrtc.WithSettingEngine(se)), udp
}

// serveNetSim shows the simulated network, or changes it when given
// settings:  curl -d "loss=8&delay=50ms" http://localhost:8080/netsim
func (s *Server) serveNetSim(w http.ResponseWriter, r *http.Request) {
	r.ParseForm()
	if len(r.Form) > 0 {
		var parts []string
		for key, values := range r.Form {
			for _, v := range values {
				parts = append(parts, key+"="+v)
			}
		}
		cfg, err := netsim.Parse(strings.Join(parts, ","))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.cfg.NetSim.Set(cfg)
		log.Printf("signaling: simulated network now: %s", cfg)
	}
	fmt.Fprintln(w, s.cfg.NetSim.Get())
}

// tierMessage is what the server sends on "control" when the tier changes,
// and when the channel opens:
//
//	{"type":"tier","name":"T3","width":1280,"height":720,"fps":60,"bitrate":3500000,"mode":"adaptive","reason":"down: loss 4.2% > 3%"}
type tierMessage struct {
	Type    string `json:"type"`
	Name    string `json:"name"`
	Width   int    `json:"width"`
	Height  int    `json:"height"`
	FPS     int    `json:"fps"`
	Bitrate int    `json:"bitrate"`
	Mode    string `json:"mode"`
	Reason  string `json:"reason,omitempty"`
}

// tierMessage returns the JSON. It goes out with SendText: a text message,
// which the browser gets as a string (Send would make it binary).
func (s *Server) tierMessage(t encoder.Tier, reason string) string {
	b, _ := json.Marshal(tierMessage{"tier", t.Name, t.Width, t.Height, t.FPS, t.Bitrate, s.abr.Mode().String(), reason})
	return string(b)
}

// broadcast sends msg on every browser's control channel, and returns how
// many it went to.
func (s *Server) broadcast(msg string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for sess := range s.sessions {
		if sess.control.ReadyState() == webrtc.DataChannelStateOpen && sess.control.SendText(msg) == nil {
			n++
		}
	}
	return n
}

// openControls returns how many browsers have their control channel open.
func (s *Server) openControls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for sess := range s.sessions {
		if sess.control.ReadyState() == webrtc.DataChannelStateOpen {
			n++
		}
	}
	return n
}

// onControl handles a message from a browser's control channel.
func (s *Server) onControl(msg []byte) {
	if s.abr == nil {
		return
	}
	var head struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(msg, &head) != nil || head.Type != "stats" {
		return
	}
	var stats abr.ClientStats
	if err := json.Unmarshal(msg, &stats); err == nil {
		s.abr.OnStats(stats)
	}
}

// Handler returns the server's HTTP handler: /ws, /bench/..., /netsim (with
// NetSim) and the files of WebDir.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.serveWS)
	mux.HandleFunc("/bench/mode", s.serveBenchMode)
	mux.HandleFunc("/bench/start", s.serveBenchStart)
	mux.HandleFunc("/bench/result", s.serveBenchResult)
	if s.cfg.NetSim != nil {
		mux.HandleFunc("/netsim", s.serveNetSim)
	}
	mux.Handle("/", http.FileServer(http.Dir(s.cfg.WebDir)))
	return mux
}

// ListenAndServe serves until Close is called, then returns nil.
func (s *Server) ListenAndServe() error {
	l, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("signaling: %w", err)
	}
	s.mu.Lock()
	s.http = &http.Server{Handler: s.Handler()}
	srv := s.http
	s.mu.Unlock()
	log.Printf("signaling: open http://%s in Chrome or Edge", l.Addr())
	if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Close stops serving and disconnects every browser.
func (s *Server) Close() {
	s.mu.Lock()
	srv := s.http
	sessions := make([]*session, 0, len(s.sessions))
	for sess := range s.sessions {
		sessions = append(sessions, sess)
	}
	s.mu.Unlock()
	if srv != nil {
		srv.Close()
	}
	for _, sess := range sessions {
		sess.close()
	}
	if s.udp != nil {
		s.udp.Close()
	}
}

// Sessions returns how many browsers are connected.
func (s *Server) Sessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions)
}

// message is what goes over the WebSocket, in both directions:
//
//	{"type": "offer",     "sdp": "..."}              server -> browser
//	{"type": "answer",    "sdp": "..."}              browser -> server
//	{"type": "candidate", "candidate": {...}}        both ways
type message struct {
	Type      string                   `json:"type"`
	SDP       string                   `json:"sdp,omitempty"`
	Candidate *webrtc.ICECandidateInit `json:"candidate,omitempty"`
}

func (s *Server) serveWS(w http.ResponseWriter, r *http.Request) {
	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return // Upgrade has already answered with an error
	}
	sess, err := s.newSession(ws)
	if err != nil {
		log.Printf("signaling: %v", err)
		ws.Close()
		return
	}
	s.mu.Lock()
	s.sessions[sess] = true
	n := len(s.sessions)
	s.mu.Unlock()
	log.Printf("signaling: browser %s connected (%d connected)", r.RemoteAddr, n)

	sess.run() // until the browser leaves

	s.mu.Lock()
	delete(s.sessions, sess)
	n = len(s.sessions)
	s.mu.Unlock()
	log.Printf("signaling: browser %s left (%d connected)", r.RemoteAddr, n)
}

// writeJSON sends one message. The WebSocket allows one writer at a time.
func (sess *session) writeJSON(m message) error {
	sess.writeMu.Lock()
	defer sess.writeMu.Unlock()
	return sess.ws.WriteJSON(m)
}

// session is one browser.
type session struct {
	ws      *websocket.Conn
	writeMu sync.Mutex
	pc      *webrtc.PeerConnection
	control *webrtc.DataChannel

	closeOnce sync.Once
}

// newSession creates the browser's PeerConnection with the video track and
// both DataChannels, and sends it the offer.
func (s *Server) newSession(ws *websocket.Conn) (*session, error) {
	pc, err := s.api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, fmt.Errorf("creating a PeerConnection: %w", err)
	}
	sess := &session{ws: ws, pc: pc}
	fail := func(what string, err error) (*session, error) {
		pc.Close()
		return nil, fmt.Errorf("%s: %w", what, err)
	}

	// The server only sends video.
	tr, err := pc.AddTransceiverFromTrack(s.media.Track(), webrtc.RTPTransceiverInit{Direction: webrtc.RTPTransceiverDirectionSendonly})
	if err != nil {
		return fail("adding the video track", err)
	}
	go s.media.ServeRTCP(tr.Sender())

	unordered, noRetransmits := false, uint16(0)
	inputDC, err := pc.CreateDataChannel("input", &webrtc.DataChannelInit{Ordered: &unordered, MaxRetransmits: &noRetransmits})
	if err != nil {
		return fail("creating the input channel", err)
	}
	controlDC, err := pc.CreateDataChannel("control", nil)
	if err != nil {
		return fail("creating the control channel", err)
	}
	sess.control = controlDC
	for _, dc := range []*webrtc.DataChannel{inputDC, controlDC} {
		dc.OnOpen(func() { log.Printf("signaling: %q channel open", dc.Label()) })
	}
	inputDC.OnMessage(func(m webrtc.DataChannelMessage) {
		if s.input != nil {
			s.input.Handle(m.Data)
		}
	})
	controlDC.OnMessage(func(m webrtc.DataChannelMessage) { s.onControl(m.Data) })
	if s.abr != nil {
		controlDC.OnOpen(func() {
			log.Printf("signaling: %q channel open", controlDC.Label())
			controlDC.SendText(s.tierMessage(s.abr.Tier(), "")) // the tier so far
		})
	}

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		log.Printf("signaling: connection %s", state)
		if state == webrtc.PeerConnectionStateFailed || state == webrtc.PeerConnectionStateClosed {
			go sess.close() // ends run, which ends the session; not here, inside Pion's callback
		}
	})

	// Candidates are sent as they are found (trickle ICE), but only after
	// the offer: the browser cannot use one before it has the offer.
	offerSent := make(chan struct{})
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return // all candidates found
		}
		<-offerSent
		init := c.ToJSON()
		sess.writeJSON(message{Type: "candidate", Candidate: &init})
	})

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		return fail("creating the offer", err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		close(offerSent)
		return fail("setting the offer", err)
	}
	err = sess.writeJSON(message{Type: "offer", SDP: offer.SDP})
	close(offerSent)
	if err != nil {
		return fail("sending the offer", err)
	}
	return sess, nil
}

// run reads the browser's messages until the WebSocket or the
// PeerConnection closes, then closes both.
func (sess *session) run() {
	defer sess.close()
	for {
		var m message
		if err := sess.ws.ReadJSON(&m); err != nil {
			return // the browser left, or sent something that is not JSON
		}
		switch m.Type {
		case "answer":
			err := sess.pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: m.SDP})
			if err != nil {
				log.Printf("signaling: bad answer: %v", err)
				return
			}
		case "candidate":
			// An empty candidate means the browser has sent them all.
			if m.Candidate != nil && m.Candidate.Candidate != "" {
				if err := sess.pc.AddICECandidate(*m.Candidate); err != nil {
					log.Printf("signaling: bad candidate: %v", err)
				}
			}
		default:
			log.Printf("signaling: unknown message type %q", m.Type)
		}
	}
}

func (sess *session) close() {
	sess.closeOnce.Do(func() {
		sess.ws.Close()
		sess.pc.Close()
	})
}
