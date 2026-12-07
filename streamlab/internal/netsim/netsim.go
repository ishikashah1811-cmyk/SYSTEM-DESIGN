// Package netsim makes the server's WebRTC socket behave like a bad network:
// it drops packets in both directions and delays the ones it sends. It is a
// development aid, for testing the ABR without Clumsy, or where Clumsy cannot
// catch localhost traffic. The benchmarks use Clumsy (README section 1).
package netsim

import (
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pion/transport/v5"
	"github.com/pion/transport/v5/stdnet"
)

// Config is how bad the network is. The zero value is a perfect network.
type Config struct {
	LossPct float64       // drop this share of packets, in each direction
	Delay   time.Duration // add this to every packet the server sends
}

// On reports whether c changes anything.
func (c Config) On() bool { return c.LossPct > 0 || c.Delay > 0 }

func (c Config) String() string {
	return fmt.Sprintf("loss %.1f%% each way, +%v on sent packets", c.LossPct, c.Delay)
}

// Parse reads a config like "loss=5,delay=50ms". An empty string is a
// perfect network.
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
		default:
			err = fmt.Errorf("unknown setting (use loss=<percent>, delay=<duration>)")
		}
		if err != nil {
			return Config{}, fmt.Errorf("netsim: %q: %w", part, err)
		}
	}
	return c, nil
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
		return &Conn{UDPConn: udp, cfg: n.cfg}, nil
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
		return &Conn{UDPConn: udp, cfg: n.cfg}, nil
	}
	return c, nil
}

// Conn is a UDP socket that drops and delays packets. Its other methods are
// those of the socket it wraps.
type Conn struct {
	*net.UDPConn
	cfg *atomic.Pointer[Config]

	Dropped atomic.Int64 // packets dropped so far, both ways
}

// Wrap returns c behaving as cfg says.
func Wrap(c *net.UDPConn, cfg Config) *Conn {
	p := &atomic.Pointer[Config]{}
	p.Store(&cfg)
	return &Conn{UDPConn: c, cfg: p}
}

func (c *Conn) drop() bool {
	if loss := c.cfg.Load().LossPct; loss > 0 && rand.Float64()*100 < loss {
		c.Dropped.Add(1)
		return true
	}
	return false
}

// send sends b now, or after the delay. A dropped packet is reported as sent,
// as it would be on a real network.
func (c *Conn) send(b []byte, write func([]byte) (int, error)) (int, error) {
	if c.drop() {
		return len(b), nil
	}
	delay := c.cfg.Load().Delay
	if delay <= 0 {
		return write(b)
	}
	late := append([]byte(nil), b...)
	time.AfterFunc(delay, func() { write(late) })
	return len(b), nil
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
