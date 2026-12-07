package media

import (
	"net"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/rtcp"
	"github.com/pion/rtp"
	"github.com/pion/webrtc/v4"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/encoder"
)

func packet(ssrc uint32, seq uint16, ts uint32) *rtp.Packet {
	return &rtp.Packet{Header: rtp.Header{Version: 2, PayloadType: 96, SSRC: ssrc, SequenceNumber: seq, Timestamp: ts}, Payload: []byte{1, 2}}
}

func TestRewriteCarriesOnAfterARestart(t *testing.T) {
	r := rewriter{clockRate: ClockRate}
	now := time.Unix(1000, 0)
	for i := range 10 { // the first ffmpeg: its numbers pass through unchanged
		p := packet(111, uint16(1000+i), uint32(5000+1500*i))
		if newStream, drop := r.rewrite(p, now); drop || newStream != (i == 0) {
			t.Fatalf("packet %d: newStream %v, drop %v", i, newStream, drop)
		}
		if p.SequenceNumber != uint16(1000+i) || p.Timestamp != uint32(5000+1500*i) {
			t.Fatalf("packet %d of the first stream changed: %d %d", i, p.SequenceNumber, p.Timestamp)
		}
	}
	// ffmpeg restarts 100ms later, with new random numbers.
	now = now.Add(100 * time.Millisecond)
	for i := range 3 {
		p := packet(222, uint16(40000+i), uint32(7+1500*i))
		newStream, _ := r.rewrite(p, now)
		if newStream != (i == 0) {
			t.Fatalf("packet %d of the second stream: newStream %v", i, newStream)
		}
		if want := uint16(1010 + i); p.SequenceNumber != want {
			t.Errorf("sequence number %d, want %d", p.SequenceNumber, want)
		}
		// 100ms after the last timestamp, 18500, is 9000 ticks later.
		if want := uint32(18500 + 9000 + 1500*i); p.Timestamp != want {
			t.Errorf("timestamp %d, want %d", p.Timestamp, want)
		}
	}
	// A late packet of the first ffmpeg is dropped, not sent with a jump.
	if _, drop := r.rewrite(packet(111, 1010, 20000), now); !drop {
		t.Error("a late packet of the old stream was not dropped")
	}
}

func TestRewriteWrapsAround(t *testing.T) {
	r := rewriter{clockRate: ClockRate}
	now := time.Unix(1000, 0)
	for i := range 4 { // 65534, 65535, 0, 1
		r.rewrite(packet(1, uint16(65534+i), uint32(4294967000+1500*i)), now)
	}
	p := packet(2, 9, 9)
	r.rewrite(p, now.Add(time.Millisecond))
	if p.SequenceNumber != 2 {
		t.Errorf("after wrapping, sequence number %d, want 2", p.SequenceNumber)
	}
	base := uint32(4294967000) // the last timestamp, 4500, has wrapped past 0
	if want := base + 4500 + 90; p.Timestamp != want {
		t.Errorf("after wrapping, timestamp %d, want %d", p.Timestamp, want)
	}
}

func TestStartsNAL(t *testing.T) {
	for _, c := range []struct {
		name    string
		payload []byte
		sps     bool
	}{
		{"single SPS", []byte{0x67, 0x42}, true},
		{"single slice", []byte{0x41, 0x9a}, false},
		{"STAP-A with SPS and PPS", []byte{0x78, 0, 2, 0x67, 0x42, 0, 2, 0x68, 0xce}, true},
		{"STAP-A without SPS", []byte{0x78, 0, 2, 0x06, 0x05, 0, 2, 0x68, 0xce}, false},
		{"first piece of an SPS", []byte{0x7c, 0x87, 0x42}, true},
		{"later piece of an SPS", []byte{0x7c, 0x07, 0x42}, false},
	} {
		if got := startsNAL(c.payload, nalSPS); got != c.sps {
			t.Errorf("%s: %v, want %v", c.name, got, c.sps)
		}
	}
	if !startsNAL([]byte{0x7c, 0x85, 0}, nalIDR) {
		t.Error("the first piece of a keyframe slice was not found")
	}
}

// TestForwardsToWebRTC sends RTP from two fake ffmpeg streams to the
// Pipeline and receives the track over a real WebRTC connection.
func TestForwardsToWebRTC(t *testing.T) {
	p := NewPipeline(0)
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	received, sendPLI := connect(t, p)

	out, err := net.Dial("udp", net.JoinHostPort("127.0.0.1", strconv.Itoa(p.Port())))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	send := func(ssrc uint32, seq uint16, ts uint32, payload []byte) {
		pkt := packet(ssrc, seq, ts)
		pkt.Payload = payload
		b, _ := pkt.Marshal()
		out.Write(b)
	}
	sps := []byte{0x67, 0x42, 0xe0, 0x1f}
	slice := []byte{0x41, 0x9a, 0x00}
	var seq uint16
	for i := range 30 { // first stream
		payload := slice
		if i%10 == 0 {
			payload = sps
		}
		send(111, 500+uint16(i), uint32(1500*i), payload)
		time.Sleep(2 * time.Millisecond)
	}
	for i := range 30 { // second stream, after a "restart"
		send(222, 60000+uint16(i), 123456+uint32(1500*i), slice)
		time.Sleep(2 * time.Millisecond)
	}

	var got []*rtp.Packet
	timeout := time.After(5 * time.Second)
	for len(got) < 60 {
		select {
		case pkt := <-received:
			got = append(got, pkt)
		case <-timeout:
			t.Fatalf("received %d of 60 packets", len(got))
		}
	}
	for i, pkt := range got {
		if i == 0 {
			seq = pkt.SequenceNumber
			continue
		}
		if pkt.SequenceNumber != seq+uint16(i) {
			t.Fatalf("packet %d has sequence number %d, want %d: the restart made a gap", i, pkt.SequenceNumber, seq+uint16(i))
		}
		if int32(pkt.Timestamp-got[i-1].Timestamp) < 0 {
			t.Fatalf("packet %d's timestamp goes backwards", i)
		}
	}
	if s := p.Stats(); s.Packets != 60 || s.Streams != 2 || s.Keyframes != 3 {
		t.Errorf("stats %+v, want 60 packets, 2 streams, 3 keyframes", s)
	}

	// A browser that lost a keyframe sends a PLI; the stream has had no
	// keyframe for longer than keyframeWait, so the Pipeline asks for one.
	var asked atomic.Int32
	p.SetKeyframeRequester(func() { asked.Add(1) })
	p.mu.Lock()
	p.keyframeWait = 20 * time.Millisecond
	p.mu.Unlock()
	time.Sleep(50 * time.Millisecond)
	send(222, 60030, 123456+1500*30, slice) // video still flowing
	time.Sleep(20 * time.Millisecond)
	sendPLI()
	sendPLI() // a second request right after is not repeated
	deadline := time.Now().Add(2 * time.Second)
	for p.Stats().KeyframeRequests < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	if s := p.Stats(); s.KeyframeRequests != 2 || asked.Load() != 1 {
		t.Errorf("%d keyframe requests, %d asked of the encoder; want 2 and 1", s.KeyframeRequests, asked.Load())
	}
}

// TestFFmpegRestartIsSeamless runs a real ffmpeg (test pattern, CPU
// encoder), restarts it at another tier, and checks that the WebRTC receiver
// sees one continuous stream.
func TestFFmpegRestartIsSeamless(t *testing.T) {
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is not installed")
	}
	if out, _ := exec.Command(ffmpeg, "-hide_banner", "-encoders").Output(); !strings.Contains(string(out), "libx264") {
		t.Skip("this ffmpeg has no libx264")
	}
	p := NewPipeline(0)
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	received, _ := connect(t, p)

	enc := encoder.NewManager(encoder.Config{
		Source: encoder.SourceTest, Codec: "libx264",
		Output: "rtp://127.0.0.1:" + strconv.Itoa(p.Port()), Log: testLog{t},
	})
	t1, _ := encoder.TierByName("T1")
	if err := enc.Start(t1); err != nil {
		t.Fatal(err)
	}
	defer enc.Stop()
	before := collect(received, 1500*time.Millisecond)
	t0, _ := encoder.TierByName("T0")
	if err := enc.Restart(t0); err != nil {
		t.Fatal(err)
	}
	after := collect(received, 1500*time.Millisecond)
	all := append(before, after...)
	if len(before) == 0 || len(after) == 0 {
		t.Fatalf("%d packets before the restart, %d after", len(before), len(after))
	}
	for i := 1; i < len(all); i++ {
		if all[i].SequenceNumber != all[i-1].SequenceNumber+1 {
			t.Fatalf("sequence number %d after %d (packet %d of %d)", all[i].SequenceNumber, all[i-1].SequenceNumber, i, len(all))
		}
		if int32(all[i].Timestamp-all[i-1].Timestamp) < 0 {
			t.Fatalf("timestamp goes backwards at packet %d", i)
		}
	}
	s := p.Stats()
	if s.Streams != 2 {
		t.Errorf("%d streams, want 2", s.Streams)
	}
	t.Logf("%d packets, one continuous stream across the restart; stats %+v", len(all), s)
}

// connect makes a WebRTC connection from a sender with p's track to a
// receiver, both on this machine. It returns the packets the receiver gets,
// and a function that makes the receiver send a PLI.
func connect(t *testing.T, p *Pipeline) (<-chan *rtp.Packet, func()) {
	t.Helper()
	var se webrtc.SettingEngine
	se.SetIncludeLoopbackCandidate(true)
	se.SetIPFilter(func(ip net.IP) bool { return ip.IsLoopback() }) // stay on this machine
	api := webrtc.NewAPI(webrtc.WithSettingEngine(se))

	sender, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sender.Close() })
	rtpSender, err := sender.AddTrack(p.Track())
	if err != nil {
		t.Fatal(err)
	}
	go p.ServeRTCP(rtpSender)

	receiver, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { receiver.Close() })
	received := make(chan *rtp.Packet, 10000)
	ssrc := make(chan webrtc.SSRC, 1)
	receiver.OnTrack(func(track *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		ssrc <- track.SSRC()
		for {
			pkt, _, err := track.ReadRTP()
			if err != nil {
				return
			}
			received <- pkt
		}
	})

	offer, err := sender.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered := webrtc.GatheringCompletePromise(sender)
	sender.SetLocalDescription(offer)
	<-gathered
	if err := receiver.SetRemoteDescription(*sender.LocalDescription()); err != nil {
		t.Fatal(err)
	}
	answer, err := receiver.CreateAnswer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered = webrtc.GatheringCompletePromise(receiver)
	receiver.SetLocalDescription(answer)
	<-gathered
	if err := sender.SetRemoteDescription(*receiver.LocalDescription()); err != nil {
		t.Fatal(err)
	}

	connected := make(chan struct{})
	sender.OnConnectionStateChange(func(s webrtc.PeerConnectionState) {
		if s == webrtc.PeerConnectionStateConnected {
			close(connected)
		}
	})
	if sender.ConnectionState() != webrtc.PeerConnectionStateConnected {
		select {
		case <-connected:
		case <-time.After(10 * time.Second):
			t.Fatal("WebRTC did not connect")
		}
	}

	var mediaSSRC atomic.Uint32
	sendPLI := func() {
		if mediaSSRC.Load() == 0 {
			select {
			case s := <-ssrc:
				mediaSSRC.Store(uint32(s))
			case <-time.After(5 * time.Second):
				t.Fatal("no track to send a PLI for")
			}
		}
		receiver.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: mediaSSRC.Load()}})
	}
	return received, sendPLI
}

func collect(received <-chan *rtp.Packet, d time.Duration) []*rtp.Packet {
	var got []*rtp.Packet
	timeout := time.After(d)
	for {
		select {
		case pkt := <-received:
			got = append(got, pkt)
		case <-timeout:
			return got
		}
	}
}

type testLog struct{ t *testing.T }

func (l testLog) Write(b []byte) (int, error) {
	l.t.Logf("ffmpeg: %s", strings.TrimSpace(string(b)))
	return len(b), nil
}
