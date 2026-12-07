package netsim

import (
	"net"
	"strconv"
	"testing"
	"time"
)

func pair(t *testing.T, cfg Config) (*Conn, *net.UDPConn) {
	t.Helper()
	a, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	b, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	a.SetReadBuffer(1 << 20)
	b.SetReadBuffer(1 << 20)
	return Wrap(a, cfg), b
}

func count(c *net.UDPConn, wait time.Duration) int {
	buf := make([]byte, 100)
	n := 0
	for {
		c.SetReadDeadline(time.Now().Add(wait))
		if _, err := c.Read(buf); err != nil {
			return n
		}
		n++
	}
}

func TestDropsSentPackets(t *testing.T) {
	sim, peer := pair(t, Config{LossPct: 20})
	for range 2000 {
		sim.WriteTo([]byte("x"), peer.LocalAddr())
	}
	got := count(peer, 200*time.Millisecond)
	// 1600 expected; allow for chance.
	if got < 1450 || got > 1750 {
		t.Fatalf("%d of 2000 arrived with 20%% loss", got)
	}
	if d := sim.Dropped.Load(); int(d)+got != 2000 {
		t.Fatalf("%d dropped + %d arrived != 2000", d, got)
	}
}

func TestDropsReceivedPackets(t *testing.T) {
	sim, peer := pair(t, Config{LossPct: 50})
	for range 1000 {
		peer.WriteTo([]byte("x"), sim.LocalAddr())
	}
	buf := make([]byte, 100)
	got := 0
	for {
		sim.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		if _, _, err := sim.ReadFromUDPAddrPort(buf); err != nil {
			break
		}
		got++
	}
	if got < 400 || got > 600 {
		t.Fatalf("%d of 1000 read with 50%% loss", got)
	}
}

func TestDelaysSentPackets(t *testing.T) {
	sim, peer := pair(t, Config{Delay: 80 * time.Millisecond})
	start := time.Now()
	sim.WriteTo([]byte("x"), peer.LocalAddr())
	if count(peer, 50*time.Millisecond) != 0 {
		t.Fatal("the packet arrived before the delay")
	}
	if count(peer, 200*time.Millisecond) != 1 {
		t.Fatal("the packet never arrived")
	}
	if d := time.Since(start); d < 80*time.Millisecond {
		t.Fatalf("arrived after %v", d)
	}
}

func TestChangesWhileRunning(t *testing.T) {
	n := NewNet(nil, Config{LossPct: 100})
	a, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	sim := &Conn{UDPConn: a, cfg: n.cfg}
	_, peer := pair(t, Config{})
	defer a.Close()
	sim.WriteTo([]byte("x"), peer.LocalAddr())
	if count(peer, 50*time.Millisecond) != 0 {
		t.Fatal("sent with 100% loss")
	}
	n.Set(Config{})
	sim.WriteTo([]byte("x"), peer.LocalAddr())
	if count(peer, 50*time.Millisecond) != 1 {
		t.Fatal("not sent after Set(perfect network)")
	}
	if n.Get().On() {
		t.Fatal("Get after Set(perfect network) is on")
	}
}

func TestParse(t *testing.T) {
	c, err := Parse("loss=8, delay=50ms")
	if err != nil || c.LossPct != 8 || c.Delay != 50*time.Millisecond || !c.On() {
		t.Fatalf("Parse = %+v, %v", c, err)
	}
	if c, err := Parse(""); err != nil || c.On() {
		t.Fatalf("Parse(\"\") = %+v, %v", c, err)
	}
	for _, bad := range []string{"loss=x", "loss=150", "delay=5", "jitter=3"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q) succeeded", bad)
		}
	}
}

func TestLeavesMDNSAlone(t *testing.T) {
	n, err := New(Config{LossPct: 50})
	if err != nil {
		t.Fatal(err)
	}
	c, err := n.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if _, ok := c.(*Conn); !ok {
		t.Fatalf("an ordinary socket is a %T, not simulated", c)
	}
	// The machine's own mDNS service may hold port 5353: then skip.
	m, err := n.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: MDNSPort})
	if err != nil {
		t.Skipf("port %d is busy: %v", MDNSPort, err)
	}
	m.Close()
	if _, ok := m.(*net.UDPConn); !ok {
		t.Fatalf("ListenUDP: the mDNS socket is a %T, want the real *net.UDPConn", m)
	}
	p, err := n.ListenPacket("udp4", "127.0.0.1:"+strconv.Itoa(MDNSPort))
	if err != nil {
		t.Skipf("port %d is busy: %v", MDNSPort, err)
	}
	p.Close()
	if _, ok := p.(*net.UDPConn); !ok {
		t.Fatalf("ListenPacket: the mDNS socket is a %T, want the real *net.UDPConn", p)
	}
}
