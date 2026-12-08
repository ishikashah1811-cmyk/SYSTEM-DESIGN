// Benchmark recorder (README M9). Open the page with ?bench=1 and leave the
// tab in front; bench/run_benchmark.py starts each run through the server,
// which tells this page on the control channel:
//
//   {"type":"bench","name":"loss3_adaptive","seconds":90,"mode":"adaptive"}
//
// The page then records one row a second: the getStats numbers, the tier the
// server is sending, stalls, and the latency probe (which runs every 2s in
// bench mode). When the time is up it sends the rows to the server as CSV,
// which saves them as bench/results/<name>.csv.
//
// Stalls are measured here, from the frames the page actually shows: a gap
// of over STALL_MS between two frames is a stall, and all of the gap counts
// as stalled time. A stall still going on is counted as it goes, so a run
// that ends frozen shows it. (The browser's own freeze numbers, also in the
// CSV, only count a freeze once it is over.)
//
// In the browser console: streamlab.bench.run (the run being recorded).

export const COLUMNS = [
  "t_s", "tier", "width", "height", "fps", "frames_shown", "stalls", "stall_ms", "kbps", "rtt_ms",
  "jitter_ms", "jitter_buffer_ms", "loss_pct", "packets_lost", "freezes", "freeze_ms", "decode_ms",
  "frames_dropped", "nacks", "plis", "probe_ms", "probes_lost",
];

export const STALL_MS = 200;

// FrameWatcher counts the frames shown and the stalls between them. Call
// onFrame(t) for every frame shown and take(t) once a period (t in ms).
export class FrameWatcher {
  constructor() {
    this.last = null; // when the last frame was shown
    this.counted = 0; // stalled time is counted up to here
    this.inStall = false;
    this.reset();
  }

  reset() {
    this.frames = 0;
    this.stalls = 0;
    this.stallMs = 0;
  }

  // watch calls onFrame for every frame the video shows.
  watch(video) {
    const next = (now) => {
      this.onFrame(now);
      video.requestVideoFrameCallback(next);
    };
    video.requestVideoFrameCallback(next);
    return this;
  }

  onFrame(t) {
    if (this.last != null && t - this.last > STALL_MS) this.stalledUntil(t);
    this.last = t;
    this.inStall = false;
    this.frames++;
  }

  // stalledUntil counts the stall that began at the last frame, up to t.
  stalledUntil(t) {
    if (!this.inStall) this.stalls++;
    this.inStall = true;
    const from = Math.max(this.last, this.counted);
    if (t > from) this.stallMs += t - from;
    this.counted = t;
  }

  // take returns the numbers since the last take (or start), including a
  // stall still going on.
  take(t) {
    if (this.last != null && t - this.last > STALL_MS) this.stalledUntil(t);
    const out = { frames: this.frames, stalls: this.stalls, stallMs: Math.round(this.stallMs) };
    this.reset();
    return out;
  }

  // start begins a new run at t: what came before is dropped, and a stall
  // going on now counts as one of the new run's.
  start(t) {
    this.take(t);
    this.inStall = false;
  }
}

// toCSV turns rows (objects with the COLUMNS as keys) into CSV text. Missing
// numbers are left empty.
export function toCSV(rows) {
  const cell = (v) => (v == null || (typeof v === "number" && !Number.isFinite(v)) ? "" : String(v));
  return [COLUMNS.join(","), ...rows.map((r) => COLUMNS.map((c) => cell(r[c])).join(","))].join("\n") + "\n";
}

// toRow makes one CSV row from a metrics sample (metrics.js), the tier
// message in force, the FrameWatcher's numbers and the probes that finished
// since the last row.
export function toRow(t, sample, tier, shown, probeMs, probesLost) {
  const mean = probeMs.length ? Math.round(probeMs.reduce((a, b) => a + b, 0) / probeMs.length) : null;
  return {
    t_s: Math.round(t * 10) / 10,
    tier: tier?.name ?? null,
    width: sample.width,
    height: sample.height,
    fps: sample.fps,
    frames_shown: shown.frames,
    stalls: shown.stalls,
    stall_ms: shown.stallMs,
    kbps: sample.kbps,
    rtt_ms: sample.rttMs,
    jitter_ms: sample.jitterMs,
    jitter_buffer_ms: sample.jitterBufferMs,
    loss_pct: sample.lossPct,
    packets_lost: sample.packetsLost,
    freezes: sample.freezes,
    freeze_ms: sample.freezeMs,
    decode_ms: sample.decodeMs,
    frames_dropped: sample.framesDropped,
    nacks: sample.nacks,
    plis: sample.plis,
    probe_ms: mean,
    probes_lost: probesLost,
  };
}

export class BenchRecorder {
  // probe is the LatencyProbe (for its lost count), frames a FrameWatcher
  // on the video, getTier returns the newest tier message, onStatus(text)
  // shows progress on the page.
  constructor({ probe, frames, getTier, onStatus = () => {}, post = postResult }) {
    this.probe = probe;
    this.frames = frames;
    this.getTier = getTier;
    this.onStatus = onStatus;
    this.post = post;
    this.run = null;
    onStatus("ready");
  }

  // start begins recording a run, dropping one still being recorded.
  start({ name, seconds, mode }) {
    clearTimeout(this.run?.deadline);
    const run = { name, seconds, mode, t0: performance.now(), rows: [], probeMs: [], lostBefore: this.probe.lost };
    // If the video stops, samples stop too: end the run anyway.
    run.deadline = setTimeout(() => this.finish(run), (seconds + 3) * 1000);
    this.frames.start(run.t0);
    this.run = run;
    console.info("bench: recording", name, mode, seconds + "s");
    this.onStatus(`recording ${name} 0/${seconds}s`);
  }

  // addProbe takes a latency probe result.
  addProbe(result) {
    this.run?.probeMs.push(result.ms);
  }

  // addSample takes a metrics sample: one row a second.
  addSample(sample) {
    const run = this.run;
    if (!run) return;
    const now = performance.now();
    const t = (now - run.t0) / 1000;
    const lost = this.probe.lost - run.lostBefore;
    run.rows.push(toRow(t, sample, this.getTier(), this.frames.take(now), run.probeMs, lost));
    run.probeMs = [];
    run.lostBefore = this.probe.lost;
    this.onStatus(`recording ${run.name} ${Math.min(Math.round(t), run.seconds)}/${run.seconds}s`);
    if (t >= run.seconds) this.finish(run);
  }

  async finish(run) {
    if (this.run !== run) return; // already finished, or replaced
    this.run = null;
    clearTimeout(run.deadline);
    try {
      await this.post(run.name, toCSV(run.rows));
      this.onStatus(`saved ${run.name} (${run.rows.length} rows)`);
    } catch (err) {
      console.error("bench: saving", run.name, err);
      this.onStatus(`could not save ${run.name}: ${err.message}`);
    }
  }
}

async function postResult(name, csv) {
  const resp = await fetch(`/bench/result?name=${encodeURIComponent(name)}`, {
    method: "POST",
    headers: { "Content-Type": "text/csv" },
    body: csv,
  });
  if (!resp.ok) throw new Error(`${resp.status} ${await resp.text()}`);
}
