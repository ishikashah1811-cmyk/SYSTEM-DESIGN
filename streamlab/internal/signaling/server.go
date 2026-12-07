// Package signaling connects browsers to the stream. It serves the browser
// client (the web/ folder) and a WebSocket at /ws. Over the WebSocket the
// server and the browser exchange what WebRTC needs to connect: an offer, an
// answer and ICE candidates (the addresses each side can be reached at).
//
// Each browser gets its own PeerConnection with the video track from the
// media pipeline and two DataChannels: "input" (unordered, no
// retransmissions: old input is useless) and "control" (reliable).
package signaling

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/pion/interceptor"
	"github.com/pion/webrtc/v4"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/abr"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/input"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/media"
)

// Config says where the server listens. The zero value of every field means
// its default.
type Config struct {
	Addr   string // the page and /ws; default "127.0.0.1:8080", this machine only
	WebDir string // the browser client's files; default "web"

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
	return c
}

// Server serves the browser client and connects each browser to the stream.
type Server struct {
	cfg   Config
	media *media.Pipeline
	input *input.Relay    // gets the "input" channel's messages
	abr   *abr.Controller // not used until M7
	api   *webrtc.API

	upgrader websocket.Upgrader

	mu       sync.Mutex
	sessions map[*session]bool
	http     *http.Server
}

// NewServer returns a Server that sends the video of m to each browser. input
// and abr may be nil.
func NewServer(cfg Config, m *media.Pipeline, input *input.Relay, abr *abr.Controller) *Server {
	cfg = cfg.withDefaults()
	return &Server{
		cfg:      cfg,
		media:    m,
		input:    input,
		abr:      abr,
		api:      newAPI(m.Track().Codec(), cfg.LoopbackOnly),
		sessions: map[*session]bool{},
	}
}

// newAPI sets up WebRTC to send one H.264 format, the one ffmpeg makes, with
// the usual extras: NACK (the browser asks again for lost packets), PLI (it
// asks for a keyframe), and RTCP reports, which give the browser its RTT and
// loss numbers.
func newAPI(codec webrtc.RTPCodecCapability, loopbackOnly bool) *webrtc.API {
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
	if loopbackOnly {
		se.SetIncludeLoopbackCandidate(true)
		se.SetIPFilter(func(ip net.IP) bool { return ip.IsLoopback() })
	}
	return webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithInterceptorRegistry(ir), webrtc.WithSettingEngine(se))
}

// Handler returns the server's HTTP handler: /ws and the files of WebDir.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.serveWS)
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
	for _, dc := range []*webrtc.DataChannel{inputDC, controlDC} {
		dc.OnOpen(func() { log.Printf("signaling: %q channel open", dc.Label()) })
	}
	inputDC.OnMessage(func(m webrtc.DataChannelMessage) {
		if s.input != nil {
			s.input.Handle(m.Data)
		}
	})
	// M7 hands control messages to the ABR controller. Until then they are
	// dropped.
	controlDC.OnMessage(func(webrtc.DataChannelMessage) {})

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
