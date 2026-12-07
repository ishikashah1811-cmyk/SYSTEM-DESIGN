// Package encoder runs ffmpeg: it captures the game window, encodes it as
// H.264 with low-latency settings, and sends it as RTP over local UDP.
//
// A Manager keeps one ffmpeg process running. If ffmpeg exits on its own,
// for example because the game window is not open yet, it starts it again
// after a short wait. Restart switches to another quality tier by starting a
// new ffmpeg with the new settings.
package encoder

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Where the video comes from.
const (
	SourceWindow = "window" // capture the game window with gdigrab (Windows)
	SourceTest   = "test"   // ffmpeg's moving test pattern, for machines without the game
	// SourceX11 captures the top-left 1280x720 of the X11 display in
	// $DISPLAY (Linux). It is for testing the game on Linux, such as on a
	// virtual Xvfb screen where the game window sits at the top-left.
	SourceX11 = "x11"
)

// Config says how to run ffmpeg. The zero value of every field means its
// default.
type Config struct {
	FFmpeg  string // path to ffmpeg; default "ffmpeg"
	Window  string // title of the window to capture; default "StreamLab Game"
	Source  string // SourceWindow (default), SourceTest or SourceX11
	Codec   string // "h264_nvenc" (default) or "libx264", the CPU encoder
	Output  string // where to send RTP; default "rtp://127.0.0.1:5004"
	SDPFile string // if set, ffmpeg writes an SDP file here, which ffplay can open

	Log        io.Writer     // ffmpeg's messages; default os.Stderr
	RetryDelay time.Duration // wait before starting ffmpeg again; default 1s
}

func (c Config) withDefaults() Config {
	if c.FFmpeg == "" {
		c.FFmpeg = "ffmpeg"
	}
	if c.Window == "" {
		c.Window = "StreamLab Game"
	}
	if c.Source == "" {
		c.Source = SourceWindow
	}
	if c.Codec == "" {
		c.Codec = "h264_nvenc"
	}
	if c.Output == "" {
		c.Output = "rtp://127.0.0.1:5004"
	}
	if c.Log == nil {
		c.Log = os.Stderr
	}
	if c.RetryDelay == 0 {
		c.RetryDelay = time.Second
	}
	return c
}

// PayloadType is the RTP payload type of the video.
const PayloadType = 96

// PacketSize is the largest RTP packet ffmpeg sends. WebRTC forwards the
// packets as they are, and they must fit in one UDP packet on any network.
const PacketSize = 1200

// Args returns ffmpeg's command line for tier t, without "ffmpeg" itself.
func (c Config) Args(t Tier) []string {
	c = c.withDefaults()
	args := []string{"-hide_banner", "-loglevel", "warning", "-nostdin", "-nostats"}

	switch c.Source {
	case SourceTest:
		args = append(args, "-re", "-f", "lavfi", "-i",
			fmt.Sprintf("testsrc2=size=1280x720:rate=%d", t.FPS))
	case SourceX11:
		display := os.Getenv("DISPLAY")
		if display == "" {
			display = ":0"
		}
		args = append(args, "-f", "x11grab", "-framerate", strconv.Itoa(t.FPS), "-draw_mouse", "0",
			"-video_size", "1280x720", "-i", display)
	default:
		// Capture at the tier's frame rate, without the mouse pointer.
		args = append(args, "-f", "gdigrab", "-framerate", strconv.Itoa(t.FPS), "-draw_mouse", "0",
			"-i", "title="+c.Window)
	}

	// Scale to the tier's size (this also fixes the size if the window is a
	// few pixels off) and convert to 4:2:0 colour, the only kind browsers
	// decode.
	args = append(args, "-an", "-vf", fmt.Sprintf("scale=%d:%d:flags=bilinear,format=yuv420p", t.Width, t.Height))

	bitrate := strconv.Itoa(t.Bitrate)
	// A small buffer keeps frame sizes even, so no frame takes long to send.
	buffer := strconv.Itoa(t.Bitrate / 4)
	gop := strconv.Itoa(t.FPS) // a keyframe every second
	switch c.Codec {
	case "libx264":
		args = append(args, "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency")
	default:
		args = append(args, "-c:v", c.Codec, "-preset", "p1", "-tune", "ull", "-rc", "cbr",
			"-zerolatency", "1", "-delay", "0", "-forced-idr", "1")
	}
	args = append(args,
		"-profile:v", "baseline", // Constrained Baseline: every browser decodes it
		"-b:v", bitrate, "-maxrate", bitrate, "-bufsize", buffer,
		"-g", gop, "-bf", "0", // no B-frames: each frame can be shown as soon as it arrives
	)
	// The encoder repeats SPS and PPS before every keyframe, so a browser
	// can start decoding at any keyframe.

	args = append(args, "-f", "rtp", "-payload_type", strconv.Itoa(PayloadType))
	if c.SDPFile != "" {
		args = append(args, "-sdp_file", c.SDPFile)
	}
	return append(args, c.Output+"?pkt_size="+strconv.Itoa(PacketSize))
}

// ErrRunning is returned by Start when the Manager is already running.
var ErrRunning = errors.New("encoder: already running")

// ErrNotRunning is returned by Restart when the Manager is not running.
var ErrNotRunning = errors.New("encoder: not running")

// Manager keeps an ffmpeg process running for the current tier.
type Manager struct {
	cfg Config

	mu      sync.Mutex
	tier    Tier
	running bool
	changes chan change   // Restart asks the supervisor for a new tier
	stop    chan struct{} // closed by Stop
	done    chan struct{} // closed when the supervisor has stopped ffmpeg and returned

	failures atomic.Int32 // ffmpeg exits in a row, each before it ran for StartupTime
}

// StartupTime is how long ffmpeg must run before it counts as started. An
// exit before then is a failure to start, such as when the game window is
// not open, or minimized.
const StartupTime = 3 * time.Second

// loudFailures is how many failures in a row show all of ffmpeg's messages.
// After that the messages are hidden, since they are the same every time,
// and only a short reminder is logged now and then.
const loudFailures = 3

type change struct {
	tier Tier
	done chan error // the new ffmpeg started, or failed to
}

// NewManager returns a Manager that runs ffmpeg as cfg says.
func NewManager(cfg Config) *Manager {
	return &Manager{cfg: cfg.withDefaults(), tier: Highest}
}

// Start starts ffmpeg at tier t. It returns an error if ffmpeg cannot be
// started at all, such as when it is not installed. If ffmpeg starts and then
// exits, the Manager starts it again until Stop is called.
func (m *Manager) Start(t Tier) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running {
		return ErrRunning
	}
	p, err := m.launch(t)
	if err != nil {
		return err
	}
	m.tier, m.running = t, true
	m.changes = make(chan change)
	m.stop = make(chan struct{})
	m.done = make(chan struct{})
	go m.supervise(t, p, m.changes, m.stop, m.done)
	return nil
}

// Restart stops ffmpeg and starts it again at tier t.
func (m *Manager) Restart(t Tier) error {
	m.mu.Lock()
	running, changes, stop := m.running, m.changes, m.stop
	m.mu.Unlock()
	if !running {
		return ErrNotRunning
	}
	c := change{t, make(chan error, 1)}
	select {
	case changes <- c:
	case <-stop:
		return ErrNotRunning
	}
	return <-c.done
}

// Stop stops ffmpeg and waits until it has exited. Stopping a Manager that is
// not running does nothing.
func (m *Manager) Stop() {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return
	}
	m.running = false
	close(m.stop)
	done := m.done
	m.mu.Unlock()
	<-done
}

// CurrentTier returns the tier ffmpeg is encoding at, or was last asked to.
func (m *Manager) CurrentTier() Tier {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tier
}

// process is one running ffmpeg.
type process struct {
	cmd     *exec.Cmd
	exited  chan struct{} // closed when it has exited
	killing atomic.Bool   // set when kill ends it, so its exit is expected
}

// launch starts one ffmpeg process.
func (m *Manager) launch(t Tier) (*process, error) {
	p := &process{cmd: exec.Command(m.cfg.FFmpeg, m.cfg.Args(t)...), exited: make(chan struct{})}
	p.cmd.Stderr = ffmpegLog{m} // ffmpeg prints the SDP on stdout: SDPFile saves it instead
	if err := p.cmd.Start(); err != nil {
		return nil, fmt.Errorf("encoder: starting ffmpeg: %w", err)
	}
	if m.failures.Load() < loudFailures {
		log.Printf("encoder: ffmpeg started at %s (pid %d)", t, p.cmd.Process.Pid)
	}
	go func() {
		err := p.cmd.Wait()
		if !p.killing.Load() {
			m.failed(err)
		}
		close(p.exited)
	}()
	go func() {
		select {
		case <-p.exited:
		case <-time.After(StartupTime):
			if m.failures.Swap(0) > loudFailures {
				log.Print("encoder: ffmpeg is running now")
			}
		}
	}()
	return p, nil
}

// failed logs that ffmpeg exited on its own.
func (m *Manager) failed(err error) {
	n := m.failures.Add(1)
	hint := ""
	if m.cfg.Source == SourceWindow {
		hint = fmt.Sprintf(" Is the %q window open, and not minimized?", m.cfg.Window)
	}
	switch {
	case n <= loudFailures:
		log.Printf("encoder: ffmpeg exited on its own (%v); starting it again in %v.%s", err, m.cfg.RetryDelay, hint)
	case n == loudFailures+1 || n%30 == 0:
		log.Printf("encoder: ffmpeg keeps exiting (%d times in a row); still trying every %v, without repeating its messages.%s",
			n, m.cfg.RetryDelay, hint)
	}
}

// ffmpegLog passes ffmpeg's messages on to Config.Log, except while ffmpeg
// keeps failing to start: then they are the same every time.
type ffmpegLog struct{ m *Manager }

func (w ffmpegLog) Write(b []byte) (int, error) {
	if w.m.failures.Load() >= loudFailures {
		return len(b), nil
	}
	return w.m.cfg.Log.Write(b)
}

// supervise watches one ffmpeg process at a time: it replaces it when asked
// for another tier, starts it again when it exits on its own, and stops it
// when the Manager stops.
func (m *Manager) supervise(t Tier, p *process, changes chan change, stop, done chan struct{}) {
	defer close(done)
	for {
		var exited <-chan struct{}
		var retry <-chan time.Time
		if p != nil {
			exited = p.exited
		} else { // the last ffmpeg failed: try again after a while
			retry = time.After(m.cfg.RetryDelay)
		}
		select {
		case <-exited:
			p = nil
		case <-retry:
			p, _ = m.relaunch(t)
		case c := <-changes:
			p.kill()
			t = c.tier
			m.mu.Lock()
			m.tier = t
			m.mu.Unlock()
			var err error
			p, err = m.relaunch(t)
			c.done <- err
		case <-stop:
			p.kill()
			return
		}
	}
}

// relaunch starts ffmpeg again, logging rather than returning a failure:
// the supervisor tries again after RetryDelay.
func (m *Manager) relaunch(t Tier) (*process, error) {
	p, err := m.launch(t)
	if err != nil {
		log.Print(err)
	}
	return p, err
}

// kill ends ffmpeg at once and waits until it has exited. Nothing is lost:
// over RTP, ffmpeg has no file to finish writing. A nil process is already
// gone.
func (p *process) kill() {
	if p == nil {
		return
	}
	p.killing.Store(true)
	p.cmd.Process.Kill()
	<-p.exited
}
