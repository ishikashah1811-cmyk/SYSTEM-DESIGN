// Package abr picks the quality tier (adaptive bitrate). The browser
// reports its network stats every second on the "control" channel; the
// Controller looks at the last 3 reports and steps the encoder down a tier
// when the network is struggling, and back up when it has been clean for a
// while (README section 6):
//
//   - down 2 tiers if loss > 10%
//   - down 1 tier if loss > 3%, or RTT > 150 ms, or a freeze in the last 3s
//   - up 1 tier only if loss < 1% and RTT < 80 ms, the tier has not changed
//     for 10s, and there was no step down in the last 15s
//   - never two changes within 5s
//
// Loss and RTT are averaged over the 3 reports, so one bad second does not
// cause a change. The 2 reports right after a change are skipped.
package abr

import (
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/encoder"
)

// The rules' numbers.
const (
	Window = 3 // reports looked at

	DownLossPct    = 3.0  // step down one tier above this loss
	DownTwoLossPct = 10.0 // step down two tiers above this loss
	DownRTTMs      = 150.0
	UpLossPct      = 1.0 // step up only below this loss...
	UpRTTMs        = 80.0
	StableForUp    = 10 * time.Second // ...and after this long on the same tier
	NoUpAfterDown  = 15 * time.Second
	MinChangeGap   = 5 * time.Second
	// SettleReports is how many reports after a change are skipped: they
	// still cover the old tier and the switch itself, which can show as a
	// short freeze.
	SettleReports = 2
)

// ClientStats is one stats report from the browser (web/metrics.js toReport).
// Times are in ms. Missing numbers (null) are 0.
type ClientStats struct {
	RTTMs    float64 `json:"rtt"`
	JitterMs float64 `json:"jitter"`
	LossPct  float64 `json:"loss"` // packets lost in the last second, in %
	Kbps     float64 `json:"kbps"`
	FPS      float64 `json:"fps"`
	Width    int     `json:"w"`
	Height   int     `json:"h"`
	Freezes  int     `json:"freezes"` // freezes that started in the last second
	FreezeMs float64 `json:"freezeMs"`
	DecodeMs float64 `json:"decode"`
	I2PMs    float64 `json:"i2p"` // median input-to-photon latency
}

// Mode is how the Controller picks the tier.
type Mode struct {
	Adaptive bool
	Fixed    encoder.Tier // the tier to stay at, when not adaptive
}

// ParseMode reads "adaptive" or "fixed:<tier>", where the tier is T0 to T4,
// "high" (T4) or "low" (T0).
func ParseMode(s string) (Mode, error) {
	if s == "adaptive" {
		return Mode{Adaptive: true}, nil
	}
	name, ok := strings.CutPrefix(s, "fixed:")
	if !ok {
		return Mode{}, fmt.Errorf(`abr: mode %q: want "adaptive" or "fixed:<tier>"`, s)
	}
	switch name {
	case "high":
		name = encoder.Highest.Name
	case "low":
		name = encoder.Tiers[0].Name
	}
	t, ok := encoder.TierByName(name)
	if !ok {
		return Mode{}, fmt.Errorf("abr: mode %q: no tier %q (T0 to T4, high, low)", s, name)
	}
	return Mode{Fixed: t}, nil
}

func (m Mode) String() string {
	if m.Adaptive {
		return "adaptive"
	}
	return "fixed:" + m.Fixed.Name
}

// switcher is what the Controller needs from the encoder.
type switcher interface {
	Restart(encoder.Tier) error
	CurrentTier() encoder.Tier
}

// Controller decides the tier.
type Controller struct {
	enc  switcher
	mode Mode
	now  func() time.Time

	mu         sync.Mutex
	window     []ClientStats // the last reports, oldest first
	tierSince  time.Time     // when the tier last changed, or the Controller started
	lastChange time.Time     // when the tier last changed; zero before the first change
	lastDown   time.Time     // when it last stepped down; zero before the first
	settle     int           // reports still to skip after a change
	listeners  []func(t encoder.Tier, reason string)
	log        io.Writer // one CSV line per report, if set
}

// NewController returns a Controller that switches enc's tier. In fixed mode
// it never switches; it only checks enc is at the fixed tier.
func NewController(enc *encoder.Manager, mode Mode) *Controller {
	return newController(enc, mode, time.Now)
}

func newController(enc switcher, mode Mode, now func() time.Time) *Controller {
	return &Controller{enc: enc, mode: mode, now: now, tierSince: now()}
}

// Mode returns how the Controller picks the tier.
func (c *Controller) Mode() Mode {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mode
}

// StartTier is where mode m starts: its fixed tier, or the highest one.
func StartTier(m Mode) encoder.Tier {
	if m.Adaptive {
		return encoder.Highest
	}
	return m.Fixed
}

// SetMode switches to mode m and starts again from StartTier(m), as if the
// server had just started. The encoder restarts even if the tier stays the
// same, so every benchmark run begins with a fresh stream.
func (c *Controller) SetMode(m Mode) error {
	start := StartTier(m)
	now := c.now()
	c.mu.Lock()
	c.mode = m
	c.window = nil
	c.tierSince, c.lastChange, c.lastDown = now, time.Time{}, time.Time{}
	c.settle = SettleReports // the restart can show as a short freeze
	if c.log != nil {
		fmt.Fprintf(c.log, "%d,%s,%s,,,,,,mode,starting at %s\n", now.UnixMilli(), m, start.Name, start.Name)
	}
	listeners := append([]func(encoder.Tier, string){}, c.listeners...)
	c.mu.Unlock()

	log.Printf("abr: mode %s, starting at %s", m, start)
	if err := c.enc.Restart(start); err != nil {
		return fmt.Errorf("abr: starting %s: %w", m, err)
	}
	for _, f := range listeners {
		f(start, "mode: "+m.String())
	}
	return nil
}

// Tier returns the current tier.
func (c *Controller) Tier() encoder.Tier { return c.enc.CurrentTier() }

// OnTierChange registers f, called after every tier change with the new tier
// and why. The signaling server uses it to tell every browser.
func (c *Controller) OnTierChange(f func(t encoder.Tier, reason string)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listeners = append(c.listeners, f)
}

// SetLog makes the Controller write one CSV line per report to w: the
// averaged numbers and what it decided.
func (c *Controller) SetLog(w io.Writer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.log = w
	fmt.Fprintln(w, "unix_ms,mode,tier,loss_pct,rtt_ms,freezes,kbps,fps,decision,reason")
}

// decision is what one report led to.
type decision struct {
	steps  int    // tiers to move: -2, -1, 0 or 1
	what   string // "down", "down2", "up", "stay", "wait", "skip"
	reason string
}

// OnStats takes one report from the browser and changes the tier if the
// rules say so.
func (c *Controller) OnStats(s ClientStats) {
	now := c.now()
	c.mu.Lock()
	tier := c.enc.CurrentTier()
	var d decision
	var loss, rtt float64
	var freezes int
	if c.settle > 0 {
		c.settle--
		d = decision{what: "skip", reason: "settling after a tier change"}
	} else {
		c.window = append(c.window, s)
		if len(c.window) > Window {
			c.window = c.window[1:]
		}
		loss, rtt, freezes = summarize(c.window)
		d = c.decide(now, tier, loss, rtt, freezes)
	}
	next := tier
	if d.steps != 0 {
		next = encoder.Tiers[clamp(tier.Level+d.steps, 0, len(encoder.Tiers)-1)]
	}
	if c.log != nil {
		fmt.Fprintf(c.log, "%d,%s,%s,%.1f,%.1f,%d,%.0f,%.0f,%s,%s\n", now.UnixMilli(), c.mode, tier.Name,
			loss, rtt, freezes, s.Kbps, s.FPS, d.what, strings.ReplaceAll(d.reason, ",", ";"))
	}
	if next == tier {
		c.mu.Unlock()
		return
	}
	c.lastChange, c.tierSince = now, now
	if d.steps < 0 {
		c.lastDown = now
	}
	c.window = nil // judge the new tier on its own reports
	c.settle = SettleReports
	listeners := append([]func(encoder.Tier, string){}, c.listeners...)
	c.mu.Unlock()

	reason := fmt.Sprintf("%s: %s", d.what, d.reason)
	log.Printf("abr: %s -> %s (%s) [loss %.1f%%, rtt %.0f ms, freezes %d]", tier.Name, next.Name, reason, loss, rtt, freezes)
	if err := c.enc.Restart(next); err != nil {
		log.Printf("abr: switching to %s: %v", next.Name, err)
		return
	}
	for _, f := range listeners {
		f(next, reason)
	}
}

// summarize averages loss and RTT over the window and counts its freezes.
func summarize(w []ClientStats) (loss, rtt float64, freezes int) {
	for _, s := range w {
		loss += s.LossPct
		rtt += s.RTTMs
		freezes += s.Freezes
	}
	n := float64(len(w))
	return loss / n, rtt / n, freezes
}

// decide applies the rules to the averaged numbers. c.mu is held.
func (c *Controller) decide(now time.Time, tier encoder.Tier, loss, rtt float64, freezes int) decision {
	if !c.mode.Adaptive {
		return decision{what: "stay", reason: "fixed mode"}
	}
	if len(c.window) < Window {
		return decision{what: "wait", reason: fmt.Sprintf("%d of %d reports", len(c.window), Window)}
	}
	var want decision
	switch {
	case loss > DownTwoLossPct:
		want = decision{steps: -2, what: "down2", reason: fmt.Sprintf("loss %.1f%% > %.0f%%", loss, DownTwoLossPct)}
	case loss > DownLossPct:
		want = decision{steps: -1, what: "down", reason: fmt.Sprintf("loss %.1f%% > %.0f%%", loss, DownLossPct)}
	case rtt > DownRTTMs:
		want = decision{steps: -1, what: "down", reason: fmt.Sprintf("rtt %.0f ms > %.0f ms", rtt, DownRTTMs)}
	case freezes > 0:
		want = decision{steps: -1, what: "down", reason: fmt.Sprintf("%d freeze(s) in the last %ds", freezes, Window)}
	case loss < UpLossPct && rtt < UpRTTMs:
		want = decision{steps: 1, what: "up", reason: fmt.Sprintf("clean: loss %.1f%%, rtt %.0f ms", loss, rtt)}
	default:
		return decision{what: "stay", reason: "between the thresholds"}
	}

	switch {
	case want.steps < 0 && tier.Level == 0:
		return decision{what: "stay", reason: want.reason + ", already at the lowest tier"}
	case want.steps > 0 && tier.Level == len(encoder.Tiers)-1:
		return decision{what: "stay", reason: "clean, already at the highest tier"}
	case !c.lastChange.IsZero() && now.Sub(c.lastChange) < MinChangeGap:
		return decision{what: "wait", reason: want.reason + ", but the last change was under 5s ago"}
	case want.steps > 0 && now.Sub(c.tierSince) < StableForUp:
		return decision{what: "wait", reason: want.reason + ", but the tier is not yet 10s old"}
	case want.steps > 0 && !c.lastDown.IsZero() && now.Sub(c.lastDown) < NoUpAfterDown:
		return decision{what: "wait", reason: want.reason + ", but the last step down was under 15s ago"}
	}
	return want
}

func clamp(x, lo, hi int) int {
	return min(max(x, lo), hi)
}
