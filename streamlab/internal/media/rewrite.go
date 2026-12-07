package media

import (
	"time"

	"github.com/pion/rtp"
)

// rewriter keeps sequence numbers and timestamps continuous when ffmpeg is
// restarted. Every ffmpeg process starts its stream with a new SSRC and
// random first numbers; the browser would see a jump and drop the stream. So
// each new stream is shifted to carry on where the last one stopped: its
// first packet gets the next sequence number, and a timestamp as far after
// the last one as the time that really passed.
type rewriter struct {
	clockRate uint32 // RTP timestamp units per second: 90000 for video

	started  bool
	ssrc     uint32 // the stream being forwarded
	previous uint32 // the stream before it, whose late packets are dropped

	seqOffset uint16 // added to each packet's sequence number
	tsOffset  uint32 // added to each packet's timestamp

	lastSeq uint16    // newest sequence number sent
	lastTS  uint32    // newest timestamp sent
	lastAt  time.Time // when the last packet was sent
}

// rewrite shifts p's sequence number and timestamp in place. It reports
// whether p starts a new stream, and whether p should be dropped: a late
// packet from the stream before the current one.
func (r *rewriter) rewrite(p *rtp.Packet, now time.Time) (newStream, drop bool) {
	switch {
	case !r.started:
		r.started = true
		r.ssrc = p.SSRC
		newStream = true
	case p.SSRC == r.previous && p.SSRC != r.ssrc:
		return false, true
	case p.SSRC != r.ssrc:
		r.previous, r.ssrc = r.ssrc, p.SSRC
		r.seqOffset = r.lastSeq + 1 - p.SequenceNumber
		ticks := uint32(now.Sub(r.lastAt).Seconds() * float64(r.clockRate))
		r.tsOffset = r.lastTS + max(ticks, 1) - p.Timestamp
		newStream = true
	}
	p.SequenceNumber += r.seqOffset
	p.Timestamp += r.tsOffset
	// Compare with wraparound: 65535 is followed by 0.
	if newStream || int16(p.SequenceNumber-r.lastSeq) > 0 {
		r.lastSeq = p.SequenceNumber
	}
	if newStream || int32(p.Timestamp-r.lastTS) > 0 {
		r.lastTS = p.Timestamp
	}
	r.lastAt = now
	return newStream, false
}

// H.264 NAL unit types (RFC 6184).
const (
	nalIDR   = 5  // a slice of a keyframe
	nalSPS   = 7  // sequence parameter set, sent before each keyframe
	nalSTAPA = 24 // several NAL units in one packet
	nalFUA   = 28 // one piece of a NAL unit
)

// startsNAL reports whether an H.264 RTP payload holds the start of a NAL
// unit of type t.
func startsNAL(payload []byte, t byte) bool {
	if len(payload) < 2 {
		return false
	}
	switch nal := payload[0] & 0x1f; nal {
	case nalSTAPA:
		for i := 1; i+2 < len(payload); {
			if payload[i+2]&0x1f == t {
				return true
			}
			i += 2 + (int(payload[i])<<8 | int(payload[i+1]))
		}
		return false
	case nalFUA:
		return payload[1]&0x80 != 0 && payload[1]&0x1f == t
	default:
		return nal == t
	}
}
