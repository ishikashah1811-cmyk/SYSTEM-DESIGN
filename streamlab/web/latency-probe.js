// Latency probe: measures input-to-photon latency, the time from a key press
// in the browser to the frame that shows its effect.
//
// The game has a marker, a 64x64 square in the top-left corner of its
// 1280x720 frame, that flips between black and white when the probe key (P)
// is pressed. The probe records when the key was pressed, sends it to the
// game, and looks at every video frame as it is shown
// (requestVideoFrameCallback) until the marker has flipped:
//
//   latency = when that frame is shown - when the key was pressed
//
// It covers everything on the way: the input channel, the relay, the game's
// next frame, capture, encoding, the network, the jitter buffer, decoding and
// display. A frame is only seen once per frame interval, so each result is
// accurate to about one frame (17 ms at 60 fps).
//
// In the browser console:
//   streamlab.probe.summary()   {count, lost, medianMs, p95Ms, ...}
//   streamlab.probe.results     every result, newest last

export const PROBE_KEY = "KeyP";

// Where the marker is, as a part of the frame. The probe reads the middle
// half of it, which stays clear of blur at the edges, even at the lowest
// quality tier (480x270, where the marker is 24 pixels wide).
const MARKER = { x: 16 / 1280, y: 16 / 720, w: 32 / 1280, h: 32 / 720 };

// percentile returns the p-th percentile (0 to 100) of the numbers in xs.
export function percentile(xs, p) {
  if (!xs.length) return null;
  const sorted = [...xs].sort((a, b) => a - b);
  const i = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[i];
}

// markerColor classifies the average brightness (0 to 255) of the marker
// area: "black", "white", or null while it is in between (a blurred frame).
export function markerColor(brightness) {
  if (brightness < 80) return "black";
  if (brightness > 175) return "white";
  return null;
}

export class LatencyProbe {
  // sendProbeKey sends the probe key press to the game.
  constructor(video, sendProbeKey, { timeoutMs = 1000, keep = 200 } = {}) {
    this.video = video;
    this.sendProbeKey = sendProbeKey;
    this.timeoutMs = timeoutMs;
    this.keep = keep;
    this.canvas = document.createElement("canvas");
    this.canvas.width = this.canvas.height = 8;
    this.ctx = this.canvas.getContext("2d", { willReadFrequently: true });
    this.color = null; // the marker's colour in the newest frame
    this.pending = null; // the probe waiting for the flip: {t0, from}
    this.results = []; // {time, ms, networkMs, displayMs}
    this.lost = 0; // probes whose flip never showed up
    this.listeners = [];
    this.watchFrames();
  }

  // onResult registers f(result), called after every measurement.
  onResult(f) {
    this.listeners.push(f);
  }

  watchFrames() {
    const video = this.video;
    if ("requestVideoFrameCallback" in HTMLVideoElement.prototype) {
      const onFrame = (now, meta) => {
        this.look(meta.expectedDisplayTime ?? now, meta.receiveTime);
        video.requestVideoFrameCallback(onFrame);
      };
      video.requestVideoFrameCallback(onFrame);
    } else {
      // Older browsers: look on every screen refresh, when the frame changed.
      let last = -1;
      const onTick = (now) => {
        if (video.currentTime !== last) {
          last = video.currentTime;
          this.look(now, undefined);
        }
        requestAnimationFrame(onTick);
      };
      requestAnimationFrame(onTick);
    }
  }

  // look reads the marker in the frame being shown at shownAt.
  look(shownAt, receivedAt) {
    const { videoWidth: w, videoHeight: h } = this.video;
    if (!w || !h) return;
    this.ctx.drawImage(this.video, MARKER.x * w, MARKER.y * h, MARKER.w * w, MARKER.h * h, 0, 0, 8, 8);
    const px = this.ctx.getImageData(0, 0, 8, 8).data;
    let sum = 0;
    for (let i = 0; i < px.length; i += 4) sum += 0.299 * px[i] + 0.587 * px[i + 1] + 0.114 * px[i + 2];
    const color = markerColor(sum / (px.length / 4));
    if (!color) return;
    this.color = color;
    const p = this.pending;
    if (p && color !== p.from) {
      this.pending = null;
      clearTimeout(p.timer);
      const result = {
        time: Date.now(),
        ms: Math.round(shownAt - p.t0),
        // Split: up to the frame's arrival (input, game, capture, encode,
        // network), and from arrival to display (jitter buffer, decode).
        networkMs: receivedAt ? Math.round(receivedAt - p.t0) : null,
        displayMs: receivedAt ? Math.round(shownAt - receivedAt) : null,
      };
      this.results.push(result);
      if (this.results.length > this.keep) this.results.shift();
      console.debug("input-to-photon", result);
      for (const f of this.listeners) f(result);
    }
  }

  // trigger starts a probe: it sends the probe key and waits for the flip.
  // pressedAt is when the key was pressed (an event's timeStamp), or now. It
  // returns false, sending nothing, while an earlier probe is still waiting
  // or before the marker has been seen: a second flip would undo the first.
  trigger(pressedAt = performance.now()) {
    if (this.pending || !this.color) return false;
    const p = { t0: pressedAt, from: this.color };
    p.timer = setTimeout(() => {
      if (this.pending === p) {
        this.pending = null; // the key press or the flip got lost on the way
        this.lost++;
      }
    }, this.timeoutMs);
    this.pending = p;
    this.sendProbeKey();
    return true;
  }

  // auto sends a probe every everyMs; auto(0) stops.
  auto(everyMs) {
    clearInterval(this.autoTimer);
    this.autoTimer = everyMs > 0 ? setInterval(() => this.trigger(), everyMs) : null;
  }

  get autoOn() {
    return this.autoTimer != null;
  }

  // summary covers the last 50 results.
  summary() {
    const ms = this.results.slice(-50).map((r) => r.ms);
    const net = this.results.slice(-50).map((r) => r.networkMs).filter((x) => x != null);
    return {
      count: this.results.length,
      lost: this.lost,
      lastMs: ms.length ? ms[ms.length - 1] : null,
      medianMs: percentile(ms, 50),
      p95Ms: percentile(ms, 95),
      networkMedianMs: percentile(net, 50),
    };
  }
}
