// Metrics collector. Every second it reads the PeerConnection's getStats()
// and turns its running totals (bytes so far, packets lost so far, ...) into
// numbers for the last second: bitrate, loss %, frames per second, and so on.
//
// In the browser console:
//   streamlab.metrics.latest    the newest sample
//   streamlab.metrics.history   the last 5 minutes of samples

// getTotals picks what the collector needs out of a getStats() report.
export function getTotals(report) {
  let video = null;
  let transport = null;
  report.forEach((s) => {
    if (s.type === "inbound-rtp" && s.kind === "video") video = s;
    else if (s.type === "transport") transport = s;
  });
  // The candidate pair in use: it has the round-trip time.
  let pair = transport?.selectedCandidatePairId ? report.get(transport.selectedCandidatePairId) : null;
  if (!pair) {
    report.forEach((s) => {
      if (s.type === "candidate-pair" && s.nominated && s.state === "succeeded") pair = s;
    });
  }
  return { at: performance.now(), video, pair };
}

const round1 = (x) => (x == null || !Number.isFinite(x) ? null : Math.round(x * 10) / 10);

// computeSample turns two getTotals() results, a second apart, into one
// sample. With no earlier totals, the per-second numbers are null.
export function computeSample(prev, cur) {
  const v = cur.video || {};
  const p = prev?.video || null;
  const seconds = prev ? (cur.at - prev.at) / 1000 : 0;
  // How much a running total grew since the last sample (never negative:
  // packetsLost can shrink when late packets turn up after all).
  const grew = (key) => (p && seconds > 0 ? Math.max(0, (v[key] ?? 0) - (p[key] ?? 0)) : null);

  const received = grew("packetsReceived");
  const lost = grew("packetsLost");
  const frames = grew("framesDecoded");
  const emitted = grew("jitterBufferEmittedCount");
  const rtt = cur.pair?.currentRoundTripTime;
  return {
    time: Date.now(), // when the sample was taken, for charts
    rttMs: round1(rtt != null ? rtt * 1000 : null),
    jitterMs: round1(v.jitter != null ? v.jitter * 1000 : null),
    // How long frames waited in the jitter buffer, on average: the delay the
    // browser adds to smooth out jitter.
    jitterBufferMs: round1(emitted ? (grew("jitterBufferDelay") / emitted) * 1000 : null),
    packetsReceived: received,
    packetsLost: lost,
    lossPct: received == null ? null : round1(received + lost > 0 ? (100 * lost) / (received + lost) : 0),
    kbps: received == null ? null : Math.round((grew("bytesReceived") * 8) / seconds / 1000),
    fps: round1(v.framesPerSecond ?? (frames != null ? frames / seconds : null)),
    width: v.frameWidth ?? null,
    height: v.frameHeight ?? null,
    decodeMs: round1(frames ? (grew("totalDecodeTime") / frames) * 1000 : null),
    freezes: grew("freezeCount"), // freezes that started in the last second
    freezeMs: round1(p ? grew("totalFreezesDuration") * 1000 : null),
    freezeCountTotal: v.freezeCount ?? 0,
    freezeSecondsTotal: round1(v.totalFreezesDuration ?? 0),
    framesDropped: grew("framesDropped"),
    keyframes: grew("keyFramesDecoded"),
    nacks: grew("nackCount"), // lost packets the browser asked for again
    plis: grew("pliCount"), // keyframes the browser asked for
  };
}

// toReport makes the short stats message the browser sends to the server
// on the "control" channel every second (the ABR controller reads it):
//
//   {"type":"stats","rtt":3.1,"jitter":1.2,"loss":0,"kbps":5900,"fps":60,
//    "w":1280,"h":720,"freezes":0,"freezeMs":0,"decode":1.4,"i2p":48}
//
// Times are in ms; i2p is the median input-to-photon latency of the recent
// probes, or null if there are none.
export function toReport(s, i2pMs) {
  return {
    type: "stats",
    rtt: s.rttMs,
    jitter: s.jitterMs,
    loss: s.lossPct,
    kbps: s.kbps,
    fps: s.fps,
    w: s.width,
    h: s.height,
    freezes: s.freezes,
    freezeMs: s.freezeMs,
    decode: s.decodeMs,
    i2p: i2pMs ?? null,
  };
}

export class Metrics {
  constructor(pc, { intervalMs = 1000, keep = 300 } = {}) {
    this.pc = pc;
    this.intervalMs = intervalMs;
    this.keep = keep;
    this.prev = null;
    this.latest = null;
    this.history = [];
    this.listeners = [];
  }

  // onSample registers f(sample), called after every sample.
  onSample(f) {
    this.listeners.push(f);
  }

  start() {
    this.timer = setInterval(() => this.poll(), this.intervalMs);
  }

  stop() {
    clearInterval(this.timer);
  }

  async poll() {
    if (this.pc.connectionState === "closed") return this.stop();
    const totals = getTotals(await this.pc.getStats());
    if (!totals.video) return; // no video yet
    const sample = computeSample(this.prev, totals);
    this.prev = totals;
    this.latest = sample;
    this.history.push(sample);
    if (this.history.length > this.keep) this.history.shift();
    console.debug("stats", sample);
    for (const f of this.listeners) f(sample);
  }
}
