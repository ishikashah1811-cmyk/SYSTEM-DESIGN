// Dashboard overlay: live charts of the last 60 seconds (RTT, jitter, loss,
// bitrate, FPS, input-to-photon latency) and a text readout, drawn over the
// video. Tier changes, which the server reports on the "control" channel,
// show as dashed lines across every chart.
//
// Charts use uPlot (web/vendor), loaded as the global uPlot.

const WINDOW_S = 60; // seconds of history shown

// The charts: what each shows, its unit, and the smallest top of its y axis
// (so a flat line near 0 does not fill the chart).
const CHARTS = [
  { key: "rttMs", title: "RTT", unit: "ms", color: "#4cc9f0", minTop: 20 },
  { key: "jitterMs", title: "Jitter", unit: "ms", color: "#b5179e", minTop: 10 },
  { key: "lossPct", title: "Loss", unit: "%", color: "#f72585", minTop: 2 },
  { key: "mbps", title: "Bitrate", unit: "Mbps", color: "#80ed99", minTop: 1 },
  { key: "fps", title: "FPS", unit: "", color: "#ffd60a", minTop: 60 },
  { key: "i2p", title: "Input-to-photon", unit: "ms", color: "#ff9f1c", minTop: 100, points: true },
];

const fmt = (x, digits = 0) => (x == null ? "–" : x.toFixed(digits));

export class Overlay {
  constructor(root, { onProbe, onAutoProbe } = {}) {
    this.root = root;
    this.now = Date.now() / 1000;
    this.data = Object.fromEntries(CHARTS.map((c) => [c.key, [[], []]])); // per chart: [times, values]
    this.markers = []; // tier changes: {time, label}
    this.tier = null;
    this.latest = null;
    this.probe = null;

    root.innerHTML = `
      <div class="readout">
        <div class="tier">tier –</div>
        <div class="line1"></div>
        <div class="line2"></div>
        <div class="line3"></div>
        <div class="buttons">
          <button class="probe" title="Measure once (or press P)">probe latency</button>
          <button class="auto">auto probe: off</button>
        </div>
      </div>
      <div class="charts"></div>`;
    root.querySelector(".probe").onclick = (e) => {
      e.currentTarget.blur(); // keys must keep going to the game
      onProbe?.();
    };
    root.querySelector(".auto").onclick = (e) => {
      e.currentTarget.blur();
      onAutoProbe?.();
    };

    const charts = root.querySelector(".charts");
    this.labels = {};
    this.plots = {};
    for (const c of CHARTS) {
      const box = document.createElement("div");
      box.className = "chart";
      box.innerHTML = `<div class="label"><span style="color:${c.color}">${c.title}</span> <b></b></div>`;
      charts.appendChild(box);
      this.labels[c.key] = box.querySelector("b");
      this.plots[c.key] = new uPlot(this.options(c), this.data[c.key], box);
    }
  }

  options(c) {
    const axis = { stroke: "#8a93a6", grid: { stroke: "#ffffff14", width: 1 }, ticks: { show: false }, font: "10px system-ui" };
    return {
      width: 250,
      height: 78,
      legend: { show: false },
      cursor: { show: false },
      scales: {
        x: { time: false, range: () => [this.now - WINDOW_S, this.now] },
        y: { range: (u, min, max) => [0, Math.max(c.minTop, (max ?? 0) * 1.15)] },
      },
      axes: [
        {
          ...axis,
          size: 18,
          splits: () => [60, 45, 30, 15, 0].map((ago) => this.now - ago),
          values: (u, splits) => splits.map((s) => `${Math.round(s - this.now)}s`),
        },
        { ...axis, size: 34, space: 20 },
      ],
      series: [
        {},
        {
          stroke: c.color,
          width: 1.5,
          fill: c.points ? undefined : c.color + "22",
          spanGaps: c.points,
          points: { show: !!c.points, size: 5, fill: c.color },
        },
      ],
      hooks: { draw: [(u) => this.drawMarkers(u)] },
    };
  }

  // drawMarkers draws the tier changes as dashed lines with their names.
  drawMarkers(u) {
    const { ctx } = u;
    const { top, height } = u.bbox;
    ctx.save();
    ctx.strokeStyle = "#ffffffaa";
    ctx.fillStyle = "#ffffffdd";
    ctx.setLineDash([4, 3]);
    ctx.font = `${10 * devicePixelRatio}px system-ui`;
    for (const m of this.markers) {
      if (m.time < this.now - WINDOW_S) continue;
      const x = Math.round(u.valToPos(m.time, "x", true));
      ctx.beginPath();
      ctx.moveTo(x, top);
      ctx.lineTo(x, top + height);
      ctx.stroke();
      ctx.fillText(m.label, x + 3 * devicePixelRatio, top + 10 * devicePixelRatio);
    }
    ctx.restore();
  }

  push(key, time, value) {
    const [xs, ys] = this.data[key];
    xs.push(time);
    ys.push(value);
    while (xs.length && xs[0] < time - WINDOW_S - 5) {
      xs.shift();
      ys.shift();
    }
  }

  redraw() {
    this.now = Date.now() / 1000;
    for (const c of CHARTS) this.plots[c.key].setData(this.data[c.key]);
  }

  // addSample takes one metrics sample (metrics.js).
  addSample(s) {
    this.latest = s;
    const t = s.time / 1000;
    this.push("rttMs", t, s.rttMs);
    this.push("jitterMs", t, s.jitterMs);
    this.push("lossPct", t, s.lossPct);
    this.push("mbps", t, s.kbps == null ? null : s.kbps / 1000);
    this.push("fps", t, s.fps);
    this.labels.rttMs.textContent = `${fmt(s.rttMs, 1)} ms`;
    this.labels.jitterMs.textContent = `${fmt(s.jitterMs, 1)} ms`;
    this.labels.lossPct.textContent = `${fmt(s.lossPct, 1)} %`;
    this.labels.mbps.textContent = `${fmt(s.kbps == null ? null : s.kbps / 1000, 2)} Mbps`;
    this.labels.fps.textContent = fmt(s.fps);
    this.showReadout();
    this.redraw();
  }

  // addLatency takes one probe result (latency-probe.js) and the summary.
  addLatency(result, summary) {
    this.push("i2p", result.time / 1000, result.ms);
    this.probe = summary;
    this.labels.i2p.textContent = `${result.ms} ms`;
    this.showReadout();
  }

  setProbeSummary(summary, autoOn) {
    this.probe = summary;
    this.root.querySelector(".auto").textContent = `auto probe: ${autoOn ? "on" : "off"}`;
    this.showReadout();
  }

  // setTier takes a tier message from the server:
  // {"type":"tier","name":"T3","width":1280,"height":720,"fps":60,"bitrate":3500000,"reason":"..."}
  setTier(t) {
    if (this.tier && this.tier.name !== t.name) {
      this.markers.push({ time: Date.now() / 1000, label: `${this.tier.name}→${t.name}` });
    }
    this.tier = t;
    this.showReadout();
    this.redraw();
  }

  showReadout() {
    const s = this.latest || {};
    const t = this.tier;
    this.root.querySelector(".tier").textContent = t
      ? `${t.name}: ${t.width}x${t.height} @ ${t.fps} fps, ${(t.bitrate / 1e6).toFixed(1)} Mbps target`
      : "tier – (the server reports it from day 3)";
    this.root.querySelector(".line1").textContent =
      `video ${s.width ?? "–"}x${s.height ?? "–"} @ ${fmt(s.fps)} fps · ${fmt(s.kbps == null ? null : s.kbps / 1000, 2)} Mbps · decode ${fmt(s.decodeMs, 1)} ms`;
    this.root.querySelector(".line2").textContent =
      `RTT ${fmt(s.rttMs, 1)} ms · jitter ${fmt(s.jitterMs, 1)} ms · buffer ${fmt(s.jitterBufferMs)} ms · loss ${fmt(s.lossPct, 1)} % · freezes ${s.freezeCountTotal ?? 0} (${fmt(s.freezeSecondsTotal, 1)} s)`;
    const p = this.probe;
    this.root.querySelector(".line3").textContent = p?.count
      ? `input-to-photon: median ${p.medianMs} ms · p95 ${p.p95Ms} ms · ${p.count} probes, ${p.lost} lost`
      : `input-to-photon: press P to measure${p?.lost ? ` (${p.lost} lost)` : ""}`;
  }

  toggle() {
    this.root.hidden = !this.root.hidden;
  }
}
