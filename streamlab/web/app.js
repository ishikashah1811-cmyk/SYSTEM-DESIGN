// StreamLab client: connects to the server over WebRTC, plays the video,
// sends keyboard and mouse input to the game, and runs the metrics, the
// latency probe and the overlay.
//
// The server sends an offer over the WebSocket at /ws; this page answers, and
// both sides send ICE candidates (the addresses they can be reached at) as
// they find them. The server opens two DataChannels: "input" (unordered,
// never resent) and "control" (reliable: stats to the server, tier changes
// to the page).
//
// Page options: ?autoprobe=2000 probes every 2s from the start, ?overlay=0
// hides the overlay, ?bench=1 records benchmark runs (bench.js; it also
// probes every 2s). Press ` (backquote) to show or hide the overlay.
//
// In the browser console, everything is under `streamlab`.

import { Metrics, toReport } from "./metrics.js";
import { LatencyProbe, PROBE_KEY } from "./latency-probe.js";
import { Overlay } from "./overlay.js";
import { BenchRecorder, FrameWatcher } from "./bench.js";

const video = document.getElementById("video");
const statusLine = document.getElementById("status");
const params = new URLSearchParams(location.search);
const streamlab = (window.streamlab = {});

// ---- Connection ----

const state = { ws: "connecting", ice: "new", input: "waiting", control: "waiting" };
const benchMode = params.get("bench") === "1";

function showStatus() {
  statusLine.innerHTML = Object.entries(state)
    .map(([name, value]) => {
      const cls = ["open", "connected"].includes(value) ? "ok"
        : ["failed", "closed", "disconnected"].includes(value) ? "bad" : "";
      return `${name}: <span class="${cls}">${value}</span>`;
    })
    .join("&nbsp;&nbsp;");
}

function connect() {
  const pc = new RTCPeerConnection();
  const ws = new WebSocket(`ws://${location.host}/ws`);
  const send = (msg) => ws.readyState === WebSocket.OPEN && ws.send(JSON.stringify(msg));
  streamlab.pc = pc;

  pc.ontrack = (e) => {
    video.srcObject = e.streams[0] || new MediaStream([e.track]);
  };
  pc.onicecandidate = (e) => {
    if (e.candidate) send({ type: "candidate", candidate: e.candidate.toJSON() });
  };
  pc.onconnectionstatechange = () => {
    state.ice = pc.connectionState;
    showStatus();
  };
  pc.ondatachannel = (e) => {
    const dc = e.channel;
    streamlab[dc.label + "Channel"] = dc; // streamlab.inputChannel, streamlab.controlChannel
    dc.onopen = () => { state[dc.label] = "open"; showStatus(); };
    dc.onclose = () => { state[dc.label] = "closed"; showStatus(); };
    if (dc.label === "control") {
      dc.onmessage = (m) => onControl(JSON.parse(typeof m.data === "string" ? m.data : new TextDecoder().decode(m.data)));
    }
  };

  // Handle messages one at a time: a candidate can only be added after the
  // offer has been set.
  let queue = Promise.resolve();
  ws.onmessage = (e) => {
    const msg = JSON.parse(e.data);
    queue = queue.then(() => handle(msg)).catch((err) => console.error("signaling:", err));
  };
  async function handle(msg) {
    if (msg.type === "offer") {
      await pc.setRemoteDescription({ type: "offer", sdp: msg.sdp });
      const answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);
      send({ type: "answer", sdp: answer.sdp });
    } else if (msg.type === "candidate") {
      await pc.addIceCandidate(msg.candidate);
    }
  }

  ws.onopen = () => { state.ws = "open"; showStatus(); };
  ws.onclose = () => { state.ws = "closed"; showStatus(); pc.close(); };
  return pc;
}

// Messages from the server on the control channel.
let tier = null; // the newest tier message
function onControl(msg) {
  if (msg.type === "tier") {
    console.info("tier", msg);
    tier = msg;
    overlay.setTier(msg);
  } else if (msg.type === "bench") {
    if (bench) bench.start(msg);
    else console.info("bench run", msg.name, "not recorded: open the page with ?bench=1");
  }
}

// ---- Input ----
// The input channel drops late or lost messages rather than resending them,
// so each message carries the state so far: every key held down, and the
// number of flaps (Space, ArrowUp, W or a left click) since the page loaded.
// While any key is held it is sent again every 100ms. A lost message is fixed
// by the next one: if a key-down is lost, the key-up brings the flap.

const sid = Math.random().toString(36).slice(2, 10); // tells this page load apart from others
let seq = 0;
let flaps = 0;
const held = new Set();
const FLAP_KEYS = new Set(["Space", "ArrowUp", "KeyW"]);

function sendInput(event) {
  const dc = streamlab.inputChannel;
  if (!dc || dc.readyState !== "open") return false;
  dc.send(JSON.stringify({ sid, seq: ++seq, ...event, held: [...held], flaps, clientTs: performance.now() }));
  return true;
}
streamlab.sendInput = sendInput;

const SCROLL_KEYS = new Set(["ArrowUp", "ArrowDown", "ArrowLeft", "ArrowRight", "Space"]);
addEventListener("keydown", (e) => {
  if (SCROLL_KEYS.has(e.code)) e.preventDefault(); // the page must not scroll
  // Auto-repeat adds nothing (held keys are resent anyway), and shortcuts
  // such as Ctrl+R belong to the browser.
  if (e.repeat || e.ctrlKey || e.metaKey || e.altKey) return;
  if (e.code === "Backquote") return overlay.toggle();
  if (e.code === PROBE_KEY) return void probe.trigger(e.timeStamp); // the probe sends it
  held.add(e.code);
  if (FLAP_KEYS.has(e.code)) flaps++;
  sendInput({ type: "keydown", key: e.code });
});
addEventListener("keyup", (e) => {
  if (held.delete(e.code)) sendInput({ type: "keyup", key: e.code });
});
// Key-ups are lost when the window loses focus: let go of every key.
addEventListener("blur", () => {
  if (held.size) {
    held.clear();
    sendInput({ type: "state" });
  }
});
setInterval(() => {
  if (held.size) sendInput({ type: "state" });
}, 100);

// Mouse: positions are 0 to 1 across the picture (not counting the black
// bars when the window's shape differs from the video's).
function videoPoint(e) {
  const r = video.getBoundingClientRect();
  const { videoWidth: vw, videoHeight: vh } = video;
  if (!vw || !vh) return null;
  const scale = Math.min(r.width / vw, r.height / vh);
  const w = vw * scale;
  const h = vh * scale;
  const x = (e.clientX - (r.left + (r.width - w) / 2)) / w;
  const y = (e.clientY - (r.top + (r.height - h) / 2)) / h;
  if (x < 0 || x > 1 || y < 0 || y > 1) return null;
  return { x: Math.round(x * 10000) / 10000, y: Math.round(y * 10000) / 10000 };
}

let moveQueued = null; // at most one mousemove per screen refresh
video.addEventListener("mousemove", (e) => {
  const first = moveQueued == null;
  moveQueued = videoPoint(e);
  if (first) {
    requestAnimationFrame(() => {
      if (moveQueued) sendInput({ type: "mousemove", ...moveQueued });
      moveQueued = null;
    });
  }
});
for (const type of ["mousedown", "mouseup"]) {
  video.addEventListener(type, (e) => {
    const point = videoPoint(e);
    if (!point) return;
    if (type === "mousedown" && e.button === 0) flaps++; // a left click flaps
    sendInput({ type, button: e.button, ...point });
  });
}
video.addEventListener("contextmenu", (e) => e.preventDefault());

// ---- Metrics, latency probe, overlay ----

const overlay = new Overlay(document.getElementById("overlay"), {
  onProbe: () => probe.trigger(),
  onAutoProbe: () => {
    probe.auto(probe.autoOn ? 0 : 2000);
    overlay.setProbeSummary(probe.summary(), probe.autoOn);
  },
});
if (params.get("overlay") === "0") overlay.toggle();

const probe = new LatencyProbe(video, () => sendInput({ type: "keydown", key: PROBE_KEY }));
probe.onResult((r) => overlay.addLatency(r, probe.summary()));
const autoprobe = Number(params.get("autoprobe")) || (benchMode ? 2000 : 0);
if (autoprobe > 0) {
  probe.auto(autoprobe);
  overlay.setProbeSummary(probe.summary(), true);
}

const bench = benchMode
  ? new BenchRecorder({
      probe,
      frames: new FrameWatcher().watch(video),
      getTier: () => tier,
      onStatus: (text) => { state.bench = text; showStatus(); },
    })
  : null;
if (bench) probe.onResult((r) => bench.addProbe(r));

const pc = connect();
const metrics = new Metrics(pc);
metrics.onSample((s) => {
  overlay.addSample(s);
  bench?.addSample(s);
  overlay.setProbeSummary(probe.summary(), probe.autoOn);
  const dc = streamlab.controlChannel;
  if (dc?.readyState === "open") dc.send(JSON.stringify(toReport(s, probe.summary().medianMs)));
});
metrics.start();

Object.assign(streamlab, { metrics, probe, overlay, bench });
showStatus();
