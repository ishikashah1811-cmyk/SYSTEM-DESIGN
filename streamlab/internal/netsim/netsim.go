// Package netsim makes the server's WebRTC socket behave like a bad network:
// it drops packets in both directions, and delays the ones it sends and caps
// their bandwidth. It is for testing the ABR without Clumsy, and a fallback
// where Clumsy cannot catch localhost traffic (bench/run_benchmark.py
// --netsim). Clumsy is the main tool (README section 1).
package netsim

import (
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pion/transport/v5"
	"github.com/pion/transport/v5/stdnet"
)

// Config is how bad the network is. The zero value is a perfect network.
type Config struct {
	LossPct  float64       // drop this share of packets, in each direction
	Delay    time.Duration // add this to every packet the server sends
	RateKbps float64       // the server sends at most this fast; 0 is no limit
}

// MaxQueue is how long a packet may wait for the bandwidth cap. Like a
// router's buffer: when sending faster than the cap, the wait grows to this,
// and then packets are dropped.
const MaxQueue = 200 * time.Millisecond

// On reports whether c changes anything.
func (c Config) On() bool { return c.LossPct > 0 || c.Delay > 0 || c.RateKbps > 0 }

func (c Config) String() string {
	s := fmt.Sprintf("loss %.1f%% each way, +%v on sent packets", c.LossPct, c.Delay)
	if c.RateKbps > 0 {
		s += fmt.Sprintf(", sending capped at %.2f Mbps", c.RateKbps/1000)
	}
	return s
}

// Parse reads a config like "loss=5,delay=50ms,rate=3mbps". The rate is in
// kbps unless it ends in "mbps". An empty string is a perfect network.
func Parse(s string) (Config, error) {
	var c Config
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		key, value, _ := strings.Cut(part, "=")
		var err error
		switch key {
		case "loss":
			c.LossPct, err = strconv.ParseFloat(strings.TrimSuffix(value, "%"), 64)
			if err == nil && (c.LossPct < 0 || c.LossPct > 100) {
				err = fmt.Errorf("not between 0 and 100")
			}
		case "delay":
			c.Delay, err = time.ParseDuration(value)
			if err == nil && c.Delay < 0 {
				err = fmt.Errorf("negative")
			}
		case "rate":
			c.RateKbps, err = parseRate(value)
		default:
			err = fmt.Errorf("unknown setting (use loss=<percent>, delay=<duration>, rate=<kbps>)")
		}
		if err != nil {
			return Config{}, fmt.Errorf("netsim: %q: %w", part, err)
		}
	}
	return c, nil
}

// parseRate reads "3000", "3000kbps" or "3mbps" as kbps.
func parseRate(s string) (float64, error) {
	s = strings.ToLower(s)
	scale := 1.0
	if v, ok := strings.CutSuffix(s, "mbps"); ok {
		s, scale = v, 1000
	} else {
		s = strings.TrimSuffix(s, "kbps")
	}
	kbps, err := strconv.ParseFloat(s, 64)
	if err == nil && kbps < 0 {
		err = fmt.Errorf("negative")
	}
	return kbps * scale, err
}

// Net is a transport.Net, the network layer Pion uses, whose UDP sockets
// follow a Config that can be changed while they run.
type Net struct {
	transport.Net
	cfg *atomic.Pointer[Config]
}

// New returns a Net over the machine's real network.
func New(cfg Config) (*Net, error) {
	base, err := stdnet.NewNet()
	if err != nil {
		return nil, err
	}
	return NewNet(base, cfg), nil
}

// NewNet wraps base.
func NewNet(base transport.Net, cfg Config) *Net {
	n := &Net{Net: base, cfg: &atomic.Pointer[Config]{}}
	n.Set(cfg)
	return n
}

// Set changes the network for every socket, at once.
func (n *Net) Set(cfg Config) { n.cfg.Store(&cfg) }

// Get returns the current network.
func (n *Net) Get() Config { return *n.cfg.Load() }

// MDNSPort is where WebRTC looks up ".local" names (mDNS). Those sockets are
// not the stream's traffic, and they are left as they are: mDNS reads packet
// details through the real socket type, and through a wrapper it fails on
// every read, using a whole CPU core and never closing.
const MDNSPort = 5353

// ListenUDP opens a UDP socket that drops and delays packets (except mDNS).
func (n *Net) ListenUDP(network string, laddr *net.UDPAddr) (transport.UDPConn, error) {
	c, err := n.Net.ListenUDP(network, laddr)
	if err != nil {
		return nil, err
	}
	if udp, ok := c.(*net.UDPConn); ok && (laddr == nil || laddr.Port != MDNSPort) {
		return newConn(udp, n.cfg), nil
	}
	return c, nil
}

// ListenPacket opens a packet socket; UDP ones drop and delay packets (except mDNS).
func (n *Net) ListenPacket(network, address string) (net.PacketConn, error) {
	c, err := n.Net.ListenPacket(network, address)
	if err != nil {
		return nil, err
	}
	if _, port, _ := net.SplitHostPort(address); port == strconv.Itoa(MDNSPort) {
		return c, nil
	}
	if udp, ok := c.(*net.UDPConn); ok {
		return newConn(udp, n.cfg), nil
	}
	return c, nil
}

// Conn is a UDP socket that drops, delays and paces packets. Its other
// methods are those of the socket it wraps.
type Conn struct {
	*net.UDPConn
	cfg *atomic.Pointer[Config]

	Dropped atomic.Int64 // packets dropped so far, both ways (loss and a full queue)

	mu        sync.Mutex
	busyUntil time.Time    // when the bandwidth cap has sent everything queued so far
	queue     chan delayed // sent packets waiting for their time, in order
	start     sync.Once    // starts the goroutine that sends them
	done      chan struct{}
	closing   sync.Once
}

// delayed is a sent packet waiting for its time.
type delayed struct {
	at    time.Time
	data  []byte
	write func([]byte) (int, error)
}

func newConn(c *net.UDPConn, cfg *atomic.Pointer[Config]) *Conn {
	return &Conn{UDPConn: c, cfg: cfg, queue: make(chan delayed, 4096), done: make(chan struct{})}
}

// Wrap returns c behaving as cfg says.
func Wrap(c *net.UDPConn, cfg Config) *Conn {
	p := &atomic.Pointer[Config]{}
	p.Store(&cfg)
	return newConn(c, p)
}

// Close closes the socket and stops sending delayed packets.
func (c *Conn) Close() error {
	c.closing.Do(func() { close(c.done) })
	return c.UDPConn.Close()
}

func (c *Conn) drop() bool {
	if loss := c.cfg.Load().LossPct; loss > 0 && rand.Float64()*100 < loss {
		c.Dropped.Add(1)
		return true
	}
	return false
}

// send sends b now, or later because of the delay or the bandwidth cap. A
// dropped packet is reported as sent, as it would be on a real network.
func (c *Conn) send(b []byte, write func([]byte) (int, error)) (int, error) {
	if c.drop() {
		return len(b), nil
	}
	cfg := c.cfg.Load()
	if cfg.Delay <= 0 && cfg.RateKbps <= 0 && len(c.queue) == 0 {
		return write(b)
	}
	now := time.Now()
	at := now
	if cfg.RateKbps > 0 {
		// The packet leaves the bottleneck once everything before it and
		// the packet itself have been sent at the capped rate.
		c.mu.Lock()
		begin := c.busyUntil
		if begin.Before(now) {
			begin = now
		}
		if begin.Sub(now) > MaxQueue {
			c.mu.Unlock()
			c.Dropped.Add(1) // the queue is full
			return len(b), nil
		}
		bits := float64(len(b)) * 8
		c.busyUntil = begin.Add(time.Duration(bits / cfg.RateKbps * float64(time.Millisecond)))
		at = c.busyUntil
		c.mu.Unlock()
	}
	c.start.Do(func() { go c.sendLater() })
	select {
	case c.queue <- delayed{at.Add(cfg.Delay), append([]byte(nil), b...), write}:
	default:
		c.Dropped.Add(1)
	}
	return len(b), nil
}

// sendLater sends the queued packets in order, each at its time.
func (c *Conn) sendLater() {
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		select {
		case <-c.done:
			return
		case p := <-c.queue:
			if wait := time.Until(p.at); wait > 0 {
				timer.Reset(wait)
				select {
				case <-timer.C:
				case <-c.done:
					return
				}
			}
			p.write(p.data)
		}
	}
}

// The reads skip dropped packets.

func (c *Conn) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		n, addr, err := c.UDPConn.ReadFrom(b)
		if err != nil || !c.drop() {
			return n, addr, err
		}
	}
}

func (c *Conn) ReadFromUDP(b []byte) (int, *net.UDPAddr, error) {
	for {
		n, addr, err := c.UDPConn.ReadFromUDP(b)
		if err != nil || !c.drop() {
			return n, addr, err
		}
	}
}

func (c *Conn) ReadFromUDPAddrPort(b []byte) (int, netip.AddrPort, error) {
	for {
		n, addr, err := c.UDPConn.ReadFromUDPAddrPort(b)
		if err != nil || !c.drop() {
			return n, addr, err
		}
	}
}

func (c *Conn) WriteTo(b []byte, addr net.Addr) (int, error) {
	return c.send(b, func(p []byte) (int, error) { return c.UDPConn.WriteTo(p, addr) })
}

func (c *Conn) WriteToUDP(b []byte, addr *net.UDPAddr) (int, error) {
	return c.send(b, func(p []byte) (int, error) { return c.UDPConn.WriteToUDP(p, addr) })
}

func (c *Conn) WriteToUDPAddrPort(b []byte, addr netip.AddrPort) (int, error) {
	return c.send(b, func(p []byte) (int, error) { return c.UDPConn.WriteToUDPAddrPort(p, addr) })
}
