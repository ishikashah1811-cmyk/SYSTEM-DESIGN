package encoder

import "fmt"

// Tier is one quality level of the stream: the size, frame rate and bitrate
// ffmpeg encodes at.
type Tier struct {
	Level   int // 0 is the lowest quality, len(Tiers)-1 the highest
	Name    string
	Width   int
	Height  int
	FPS     int
	Bitrate int // video bitrate, in bits per second
}

func (t Tier) String() string {
	return fmt.Sprintf("%s (%dx%d, %d fps, %.1f Mbps)", t.Name, t.Width, t.Height, t.FPS, float64(t.Bitrate)/1e6)
}

// Tiers are the quality levels, lowest first (README section 6).
var Tiers = []Tier{
	{0, "T0", 480, 270, 30, 500_000},
	{1, "T1", 640, 360, 30, 1_000_000},
	{2, "T2", 960, 540, 45, 2_000_000},
	{3, "T3", 1280, 720, 60, 3_500_000},
	{4, "T4", 1280, 720, 60, 6_000_000},
}

// Highest is the best quality tier, the one a stream starts at.
var Highest = Tiers[len(Tiers)-1]

// TierByName returns the tier called name, such as "T3".
func TierByName(name string) (Tier, bool) {
	for _, t := range Tiers {
		if t.Name == name {
			return t, true
		}
	}
	return Tier{}, false
}
