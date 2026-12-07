// Package media forwards ffmpeg's video to WebRTC. A Pipeline reads the RTP
// packets ffmpeg sends to a local UDP port and writes them to a WebRTC video
// track, which every connected browser receives.
package media

import (
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"
)

// ClockRate is the RTP clock of H.264 video: 90,000 ticks a second.
const ClockRate = 90000

// KeyframeWait is how long the pipeline lets a keyframe request wait for the
// next keyframe before asking for one. ffmpeg sends one every second anyway,
// so a request is normally answered without doing anything.
const KeyframeWait = 2 * time.Second

// Stats counts what a Pipeline has forwarded.
type Stats struct {
	Packets          int // RTP packets written to the track
	Bytes            int // their total size
	Keyframes        int
	Streams          int // ffmpeg streams seen: one more after each restart
	Dropped          int // late packets of an old stream, not forwarded
	KeyframeRequests int // PLI and FIR requests from browsers
}

// Pipeline reads RTP from ffmpeg and writes it to a WebRTC track.
type Pipeline struct {
	port  int
	track *webrtc.TrackLocalStaticRTP

	mu           sync.Mutex
	conn         *net.UDPConn
	done         chan struct{}
	rw           rewriter
	stats        Stats
	lastPacket   time.Time
	lastKeyframe time.Time
	lastAsked    time.Time
	askKeyframe  func()
	keyframeWait time.Duration // KeyframeWait, shorter in tests
}

// NewPipeline returns a Pipeline that will read RTP on 127.0.0.1:port once
// started.
func NewPipeline(port int) *Pipeline {
	track, err := webrtc.NewTrackLocalStaticRTP(webrtc.RTPCodecCapability{
		MimeType:    webrtc.MimeTypeH264,
		ClockRate:   ClockRate,
		SDPFmtpLine: "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f",
	}, "video", "streamlab")
	if err != nil {
		panic(err) // only happens for an invalid codec, which this is not
	}
	return &Pipeline{port: port, track: track, rw: rewriter{clockRate: ClockRate}, keyframeWait: KeyframeWait}
}

// Track returns the video track to add to each PeerConnection.
func (p *Pipeline) Track() *webrtc.TrackLocalStaticRTP { return p.track }

// SetKeyframeRequester sets the function the Pipeline calls when a browser
// needs a keyframe that is not coming on its own, such as restarting ffmpeg.
func (p *Pipeline) SetKeyframeRequester(f func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.askKeyframe = f
}

// Start opens the UDP port and starts forwarding packets.
func (p *Pipeline) Start() error {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: p.port})
	if err != nil {
		return fmt.Errorf("media: listening for RTP: %w", err)
	}
	// A keyframe arrives as a burst of packets; a small buffer would drop
	// some of them, and the browser could not show the frame.
	conn.SetReadBuffer(4 << 20)
	p.mu.Lock()
	p.conn, p.done = conn, make(chan struct{})
	p.mu.Unlock()
	go p.read(conn)
	return nil
}

// Close stops forwarding and closes the UDP port.
func (p *Pipeline) Close() {
	p.mu.Lock()
	conn, done := p.conn, p.done
	p.conn = nil
	p.mu.Unlock()
	if conn != nil {
		conn.Close()
		<-done
	}
}

// Port returns the UDP port the Pipeline reads, which is useful when it was
// started on port 0 (any free port).
func (p *Pipeline) Port() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil {
		return p.port
	}
	return p.conn.LocalAddr().(*net.UDPAddr).Port
}

func (p *Pipeline) read(conn *net.UDPConn) {
	defer close(p.done)
	buf := make([]byte, 1500)
	for {
		n, err := conn.Read(buf)
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				log.Printf("media: reading RTP: %v", err)
			}
			return
		}
		var pkt rtp.Packet
		if err := pkt.Unmarshal(buf[:n]); err != nil {
			continue // not RTP
		}
		if p.rewrite(&pkt, n) {
			// Errors here belong to single PeerConnections, which notice
			// and close on their own.
			p.track.WriteRTP(&pkt)
		}
	}
}

// rewrite updates pkt's numbers and the stats, and reports whether to
// forward it.
func (p *Pipeline) rewrite(pkt *rtp.Packet, size int) bool {
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	newStream, drop := p.rw.rewrite(pkt, now)
	if drop {
		p.stats.Dropped++
		return false
	}
	if newStream {
		p.stats.Streams++
		if p.stats.Streams > 1 {
			log.Printf("media: a new ffmpeg stream; carrying on from sequence number %d", pkt.SequenceNumber)
		}
	}
	// ffmpeg sends an SPS before every keyframe, so each SPS is one keyframe.
	if startsNAL(pkt.Payload, nalSPS) {
		p.stats.Keyframes++
		p.lastKeyframe = now
	}
	p.stats.Packets++
	p.stats.Bytes += size
	p.lastPacket = now
	return true
}

// Stats returns what the Pipeline has forwarded so far.
func (p *Pipeline) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

// RequestKeyframe handles a browser's request for a keyframe (a PLI or FIR),
// sent when it lost packets it cannot decode without. The next keyframe
// normally arrives within a second; only if video is flowing without any
// keyframe for KeyframeWait does the Pipeline call the keyframe requester,
// and then at most once per KeyframeWait.
func (p *Pipeline) RequestKeyframe() {
	now := time.Now()
	p.mu.Lock()
	p.stats.KeyframeRequests++
	ask := p.askKeyframe
	flowing := now.Sub(p.lastPacket) < time.Second
	stuck := now.Sub(p.lastKeyframe) > p.keyframeWait && now.Sub(p.lastAsked) > p.keyframeWait
	if ask == nil || !flowing || !stuck {
		p.mu.Unlock()
		return
	}
	p.lastAsked = now
	p.mu.Unlock()
	log.Print("media: no keyframe for a while; asking for one")
	go ask()
}

// ServeRTCP reads the RTCP feedback a browser sends for the track, until
// the sender closes. It must run for each PeerConnection: Pion's NACK
// handling and reports only work while RTCP is being read.
func (p *Pipeline) ServeRTCP(sender *webrtc.RTPSender) {
	for {
		packets, _, err := sender.ReadRTCP()
		if err != nil {
			return
		}
		for _, pkt := range packets {
			switch pkt.(type) {
			case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
				p.RequestKeyframe()
			}
		}
	}
}
