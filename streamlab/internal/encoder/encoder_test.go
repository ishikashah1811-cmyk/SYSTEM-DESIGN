package encoder

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// The test binary also stands in for an ffmpeg that exits at once: see
// TestStartsFFmpegAgainWhenItExits.
func TestMain(m *testing.M) {
	if f := os.Getenv("FAKE_FFMPEG_LOG"); f != "" {
		out, _ := os.OpenFile(f, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		fmt.Fprintln(out, "started")
		out.Close()
		fmt.Fprintln(os.Stderr, "fake ffmpeg: no window")
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func TestArgsCaptureWindowWithNVENC(t *testing.T) {
	args := strings.Join(Config{}.Args(Highest), " ")
	for _, want := range []string{
		"-f gdigrab -framerate 60 -draw_mouse 0 -i title=StreamLab Game",
		"scale=1280:720:flags=bilinear,format=yuv420p",
		"-c:v h264_nvenc -preset p1 -tune ull -rc cbr -zerolatency 1 -delay 0 -forced-idr 1",
		"-profile:v baseline -b:v 6000000 -maxrate 6000000 -bufsize 1500000 -g 60 -bf 0",
		"-f rtp -payload_type 96 rtp://127.0.0.1:5004?pkt_size=1200",
	} {
		if !strings.Contains(args, want) {
			t.Errorf("args lack %q:\n%s", want, args)
		}
	}
}

func TestArgsFollowTheTier(t *testing.T) {
	low, _ := TierByName("T0")
	args := strings.Join(Config{SDPFile: "stream.sdp"}.Args(low), " ")
	for _, want := range []string{"-framerate 30 ", "scale=480:270:", "-b:v 500000 ", "-g 30 ", "-sdp_file stream.sdp "} {
		if !strings.Contains(args, want) {
			t.Errorf("args lack %q:\n%s", want, args)
		}
	}
}

func TestArgsCaptureX11(t *testing.T) {
	t.Setenv("DISPLAY", ":99")
	args := strings.Join(Config{Source: SourceX11}.Args(Highest), " ")
	if want := "-f x11grab -framerate 60 -draw_mouse 0 -video_size 1280x720 -i :99 "; !strings.Contains(args, want) {
		t.Errorf("args lack %q:\n%s", want, args)
	}
}

func TestTiers(t *testing.T) {
	for i, tier := range Tiers {
		if tier.Level != i {
			t.Errorf("%s has level %d, want %d", tier.Name, tier.Level, i)
		}
		if tier.Width%2 != 0 || tier.Height%2 != 0 {
			t.Errorf("%s: 4:2:0 video needs an even size, not %dx%d", tier.Name, tier.Width, tier.Height)
		}
		if i > 0 && tier.Bitrate <= Tiers[i-1].Bitrate {
			t.Errorf("%s is not above %s", tier.Name, Tiers[i-1].Name)
		}
	}
	if _, ok := TierByName("T9"); ok {
		t.Error("TierByName found T9")
	}
}

func TestStartFailsWithoutFFmpeg(t *testing.T) {
	m := NewManager(Config{FFmpeg: "no-such-ffmpeg-here"})
	if err := m.Start(Highest); err == nil {
		m.Stop()
		t.Fatal("Start succeeded without ffmpeg")
	}
	if err := m.Restart(Highest); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("Restart on a stopped Manager: %v, want ErrNotRunning", err)
	}
	m.Stop() // does nothing
}

func TestStartsFFmpegAgainWhenItExits(t *testing.T) {
	logFile := t.TempDir() + "/starts"
	t.Setenv("FAKE_FFMPEG_LOG", logFile)
	m := NewManager(Config{FFmpeg: os.Args[0], RetryDelay: 50 * time.Millisecond, Log: discard{}})
	if err := m.Start(Highest); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(Highest); !errors.Is(err, ErrRunning) {
		t.Fatalf("second Start: %v, want ErrRunning", err)
	}
	time.Sleep(500 * time.Millisecond)
	m.Stop()
	data, _ := os.ReadFile(logFile)
	starts := strings.Count(string(data), "started")
	if starts < 3 {
		t.Fatalf("ffmpeg was started %d times in 500ms, want it started again after each exit", starts)
	}
	time.Sleep(200 * time.Millisecond)
	data, _ = os.ReadFile(logFile)
	if after := strings.Count(string(data), "started"); after != starts {
		t.Fatalf("ffmpeg was started %d more times after Stop", after-starts)
	}
}

// TestQuietWhileFailing checks that ffmpeg's messages are shown for the
// first few failures only, not once a second for as long as the game is
// not open.
func TestQuietWhileFailing(t *testing.T) {
	t.Setenv("FAKE_FFMPEG_LOG", t.TempDir()+"/starts")
	var out lockedBuffer
	m := NewManager(Config{FFmpeg: os.Args[0], RetryDelay: 20 * time.Millisecond, Log: &out})
	if err := m.Start(Highest); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	m.Stop()
	if got := strings.Count(out.String(), "fake ffmpeg: no window"); got != loudFailures {
		t.Fatalf("ffmpeg's message shown %d times, want %d", got, loudFailures)
	}
	if n := m.failures.Load(); n < 10 {
		t.Fatalf("%d failures counted in 500ms", n)
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// TestStreamsH264OverRTP runs the real ffmpeg with the CPU encoder and a
// test pattern, and checks the RTP packets it sends.
func TestStreamsH264OverRTP(t *testing.T) {
	m, conn := startStream(t)
	first := readStream(t, conn, 2*time.Second)
	if len(first) == 0 {
		t.Fatal("no RTP packets")
	}
	checkStartsWithKeyframe(t, first)

	// Switch tiers: a new ffmpeg, whose stream must start with a keyframe
	// too, or the browser cannot decode it.
	low, _ := TierByName("T0")
	if err := m.Restart(low); err != nil {
		t.Fatal(err)
	}
	if got := m.CurrentTier(); got.Name != "T0" {
		t.Fatalf("CurrentTier is %s after Restart(T0)", got.Name)
	}
	second := readStream(t, conn, 2*time.Second)
	var after []packet // the packets of the new ffmpeg
	for _, p := range second {
		if p.ssrc != first[0].ssrc {
			after = append(after, p)
		}
	}
	if len(after) == 0 {
		t.Fatal("no packets from the restarted ffmpeg")
	}
	checkStartsWithKeyframe(t, after)

	m.Stop()
	time.Sleep(100 * time.Millisecond)
	drain(conn)
	if late := readStream(t, conn, 300*time.Millisecond); len(late) > 0 {
		t.Fatalf("%d packets after Stop", len(late))
	}
}

func startStream(t *testing.T) (*Manager, *net.UDPConn) {
	t.Helper()
	ffmpeg, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg is not installed")
	}
	if out, _ := exec.Command(ffmpeg, "-hide_banner", "-encoders").Output(); !strings.Contains(string(out), "libx264") {
		t.Skip("this ffmpeg has no libx264")
	}
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	m := NewManager(Config{
		Source: SourceTest,
		Codec:  "libx264",
		Output: "rtp://" + conn.LocalAddr().String(),
		Log:    testLog{t},
	})
	low, _ := TierByName("T1")
	if err := m.Start(low); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Stop)
	return m, conn
}

// packet is what the tests need from one RTP packet.
type packet struct {
	ssrc     uint32
	seq      uint16
	size     int
	nalTypes []byte // the H.264 NAL units that start in this packet
}

// H.264 NAL unit types.
const (
	nalIDR = 5 // a keyframe
	nalSPS = 7
	nalPPS = 8
)

func readStream(t *testing.T, conn *net.UDPConn, d time.Duration) []packet {
	t.Helper()
	var packets []packet
	buf := make([]byte, 2048)
	deadline := time.Now().Add(d)
	for {
		conn.SetReadDeadline(deadline)
		n, err := conn.Read(buf)
		if err != nil {
			return packets
		}
		p, err := parseRTP(buf[:n])
		if err != nil {
			t.Fatal(err)
		}
		packets = append(packets, p)
	}
}

func drain(conn *net.UDPConn) {
	buf := make([]byte, 2048)
	for {
		conn.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
		if _, err := conn.Read(buf); err != nil {
			return
		}
	}
}

func parseRTP(b []byte) (packet, error) {
	if len(b) < 13 || b[0]>>6 != 2 {
		return packet{}, fmt.Errorf("not an RTP packet: % x", b[:min(len(b), 12)])
	}
	if pt := b[1] & 0x7f; pt != PayloadType {
		return packet{}, fmt.Errorf("payload type %d, want %d", pt, PayloadType)
	}
	if len(b) > PacketSize {
		return packet{}, fmt.Errorf("a %d-byte packet, larger than %d", len(b), PacketSize)
	}
	p := packet{ssrc: binary.BigEndian.Uint32(b[8:12]), seq: binary.BigEndian.Uint16(b[2:4]), size: len(b)}
	payload := b[12+4*int(b[0]&0x0f):]
	if b[0]&0x10 != 0 { // header extension
		payload = payload[4+4*int(binary.BigEndian.Uint16(payload[2:4])):]
	}
	switch nal := payload[0] & 0x1f; nal {
	case 24: // STAP-A: several NAL units, each after a 2-byte size
		for i := 1; i+2 < len(payload); {
			size := int(binary.BigEndian.Uint16(payload[i:]))
			p.nalTypes = append(p.nalTypes, payload[i+2]&0x1f)
			i += 2 + size
		}
	case 28: // FU-A: one piece of a NAL unit
		if payload[1]&0x80 != 0 { // the first piece
			p.nalTypes = append(p.nalTypes, payload[1]&0x1f)
		}
	default:
		p.nalTypes = append(p.nalTypes, nal)
	}
	return p, nil
}

// checkStartsWithKeyframe checks that the first NAL units of a stream are
// SPS, PPS and a keyframe, in that order, and that every later keyframe
// also comes right after an SPS and a PPS.
func checkStartsWithKeyframe(t *testing.T, packets []packet) {
	t.Helper()
	var nals []byte
	for _, p := range packets {
		for _, n := range p.nalTypes {
			if n != 6 && n != 9 { // leave out SEI messages and access unit delimiters
				nals = append(nals, n)
			}
		}
	}
	if len(nals) < 3 || !slices.Equal(nals[:3], []byte{nalSPS, nalPPS, nalIDR}) {
		t.Fatalf("stream starts with NAL units %v, want SPS (7), PPS (8), IDR (5)", nals[:min(len(nals), 8)])
	}
	keyframes := 0
	for i, n := range nals {
		if n != nalIDR || nals[i-1] == nalIDR { // not the first slice of a keyframe
			continue
		}
		keyframes++
		if i < 2 || nals[i-2] != nalSPS || nals[i-1] != nalPPS {
			t.Fatalf("keyframe at NAL unit %d without SPS and PPS before it: %v", i, nals[max(0, i-3):i+1])
		}
	}
	t.Logf("%d packets, %d keyframes, each after SPS and PPS", len(packets), keyframes)
}

type testLog struct{ t *testing.T }

func (l testLog) Write(b []byte) (int, error) {
	l.t.Logf("ffmpeg: %s", strings.TrimSpace(string(b)))
	return len(b), nil
}

type discard struct{}

func (discard) Write(b []byte) (int, error) { return len(b), nil }
