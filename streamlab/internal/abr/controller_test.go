package abr

import (
	"strings"
	"testing"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/encoder"
)

// fakeEncoder records the tiers it is switched to.
type fakeEncoder struct {
	tier     encoder.Tier
	switches []string
}

func (f *fakeEncoder) Restart(t encoder.Tier) error {
	f.tier = t
	f.switches = append(f.switches, t.Name)
	return nil
}

func (f *fakeEncoder) CurrentTier() encoder.Tier { return f.tier }

// run feeds the Controller one report a second, like the browser does.
type run struct {
	t    *testing.T
	enc  *fakeEncoder
	c    *Controller
	now  time.Time
	tell []string // what OnTierChange heard
}

func newRun(t *testing.T, start string, mode Mode) *run {
	tier, _ := encoder.TierByName(start)
	r := &run{t: t, enc: &fakeEncoder{tier: tier}, now: time.Unix(1000, 0)}
	r.c = newController(r.enc, mode, func() time.Time { return r.now })
	r.c.OnTierChange(func(t encoder.Tier, reason string) { r.tell = append(r.tell, t.Name+" "+reason) })
	return r
}

// seconds sends n reports, one a second.
func (r *run) seconds(n int, s ClientStats) {
	for range n {
		r.now = r.now.Add(time.Second)
		r.c.OnStats(s)
	}
}

func (r *run) want(tier string, switches ...string) {
	r.t.Helper()
	if got := r.enc.tier.Name; got != tier {
		r.t.Fatalf("tier %s, want %s (switches %v)", got, tier, r.enc.switches)
	}
	if strings.Join(r.enc.switches, " ") != strings.Join(switches, " ") {
		r.t.Fatalf("switches %v, want %v", r.enc.switches, switches)
	}
}

var (
	clean    = ClientStats{LossPct: 0, RTTMs: 5}
	lossy    = ClientStats{LossPct: 5, RTTMs: 5}
	veryLoss = ClientStats{LossPct: 15, RTTMs: 5}
	laggy    = ClientStats{LossPct: 0, RTTMs: 200}
	frozen   = ClientStats{LossPct: 0, RTTMs: 5, Freezes: 1}
	middling = ClientStats{LossPct: 2, RTTMs: 5} // between "up" and "down"
)

var adaptive = Mode{Adaptive: true}

func TestCleanNetworkStaysAtTheTop(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	r.seconds(60, clean)
	r.want("T4")
}

func TestLossStepsDownAndRecovers(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	r.seconds(2, lossy)
	r.want("T4") // fewer than 3 reports: no decision yet
	r.seconds(1, lossy)
	r.want("T3", "T3")
	if len(r.tell) != 1 || !strings.HasPrefix(r.tell[0], "T3 down: loss 5.0% > 3%") {
		t.Fatalf("told %q", r.tell)
	}

	// Still lossy: the next step down waits for 3 fresh reports after the 2
	// skipped ones, and at least 5s.
	r.seconds(4, lossy)
	r.want("T3", "T3")
	r.seconds(1, lossy)
	r.want("T2", "T3", "T2")

	// Clean again: no step up for 15s after the last step down.
	r.seconds(14, clean)
	r.want("T2", "T3", "T2")
	r.seconds(1, clean)
	r.want("T3", "T3", "T2", "T3")
	// Then one tier up per 10s while it stays clean.
	r.seconds(9, clean)
	r.want("T3", "T3", "T2", "T3")
	r.seconds(1, clean)
	r.want("T4", "T3", "T2", "T3", "T4")
	r.seconds(30, clean)
	r.want("T4", "T3", "T2", "T3", "T4")
}

func TestHeavyLossStepsDownTwo(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	r.seconds(3, veryLoss)
	r.want("T2", "T2")
	r.seconds(5, veryLoss)
	r.want("T0", "T2", "T0")
	r.seconds(20, veryLoss) // nothing below T0
	r.want("T0", "T2", "T0")
}

func TestOneBadSecondIsAveragedOut(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	r.seconds(5, clean)
	r.seconds(1, ClientStats{LossPct: 8}) // average (0 + 0 + 8) / 3 = 2.7%
	r.seconds(1, clean)
	r.want("T4")
}

func TestHighRTTStepsDown(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	r.seconds(3, laggy)
	r.want("T3", "T3")
	if !strings.Contains(r.tell[0], "rtt 200 ms > 150 ms") {
		t.Fatalf("told %q", r.tell)
	}
}

func TestFreezeStepsDown(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	r.seconds(2, clean)
	r.seconds(1, frozen)
	r.want("T3", "T3")
}

// The switch itself can show as a short freeze. The 2 reports after a
// change are skipped, so it does not cause another step down.
func TestOwnSwitchFreezeIsIgnored(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	r.seconds(3, lossy)
	r.want("T3", "T3")
	r.seconds(1, frozen) // the switch
	r.seconds(1, frozen)
	r.seconds(20, middling)
	r.want("T3", "T3")
}

func TestBetweenThresholdsStays(t *testing.T) {
	r := newRun(t, "T2", adaptive)
	r.seconds(60, middling)
	r.want("T2")
}

func TestFixedModeNeverSwitches(t *testing.T) {
	r := newRun(t, "T4", Mode{Fixed: encoder.Highest})
	r.seconds(30, veryLoss)
	r.seconds(30, laggy)
	r.want("T4")
}

func TestStartsLowAndClimbs(t *testing.T) {
	r := newRun(t, "T0", adaptive)
	r.seconds(9, clean)
	r.want("T0") // the tier must be 10s old first
	r.seconds(1, clean)
	r.seconds(40, clean)
	r.want("T4", "T1", "T2", "T3", "T4")
}

func TestLog(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	var csv strings.Builder
	r.c.SetLog(&csv)
	r.seconds(3, lossy)
	r.seconds(1, lossy)
	lines := strings.Split(strings.TrimSpace(csv.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("%d lines:\n%s", len(lines), csv.String())
	}
	for i, want := range []string{"unix_ms,", ",T4,5.0,5.0,0,0,0,wait,1 of 3 reports", ",T4,", ",T4,5.0,5.0,0,0,0,down,loss 5.0% > 3%", ",T3,0.0,0.0,0,0,0,skip,"} {
		if !strings.Contains(lines[i], want) {
			t.Errorf("line %d: %q lacks %q", i, lines[i], want)
		}
	}
}

func TestParseMode(t *testing.T) {
	for in, want := range map[string]string{"adaptive": "adaptive", "fixed:T2": "fixed:T2", "fixed:high": "fixed:T4", "fixed:low": "fixed:T0"} {
		m, err := ParseMode(in)
		if err != nil || m.String() != want {
			t.Errorf("ParseMode(%q) = %v, %v; want %s", in, m, err, want)
		}
	}
	for _, bad := range []string{"", "fast", "fixed:", "fixed:T9"} {
		if _, err := ParseMode(bad); err == nil {
			t.Errorf("ParseMode(%q) succeeded", bad)
		}
	}
}

// Each benchmark run switches the mode and must start like a fresh server:
// at the mode's first tier, with no memory of the last run.
func TestSetModeStartsAfresh(t *testing.T) {
	r := newRun(t, "T4", adaptive)
	r.seconds(10, veryLoss) // down to T0 in the adaptive run
	r.want("T0", "T2", "T0")

	if err := r.c.SetMode(Mode{Fixed: encoder.Highest}); err != nil {
		t.Fatal(err)
	}
	r.want("T4", "T2", "T0", "T4")
	if got := r.c.Mode().String(); got != "fixed:T4" {
		t.Fatalf("mode %s", got)
	}
	r.seconds(20, veryLoss) // fixed: stays
	r.want("T4", "T2", "T0", "T4")

	// Back to adaptive, at the same tier: the encoder still restarts.
	if err := r.c.SetMode(adaptive); err != nil {
		t.Fatal(err)
	}
	r.want("T4", "T2", "T0", "T4", "T4")
	// The 2 reports after the restart are skipped, then 3 reports fill the
	// window: the first step down comes at the 5th second, with no 5s gap
	// or hold left over from the last run.
	r.seconds(4, veryLoss)
	r.want("T4", "T2", "T0", "T4", "T4")
	r.seconds(1, veryLoss)
	r.want("T2", "T2", "T0", "T4", "T4", "T2")

	if last := r.tell[len(r.tell)-2]; last != "T4 mode: adaptive" {
		t.Fatalf("listeners heard %q", last)
	}
	if _, err := ParseMode("fixed:T9"); err == nil {
		t.Fatal("fixed:T9 parsed")
	}
}
