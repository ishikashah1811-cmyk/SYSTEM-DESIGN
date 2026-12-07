// StreamLab client: connects to the server over WebRTC and plays the video.
//
// The server sends an offer over the WebSocket at /ws; this page answers, and
// both sides send ICE candidates (the addresses they can be reached at) as
// they find them. The server opens two DataChannels: "input" and "control".

const video = document.getElementById("video");
const statusLine = document.getElementById("status");
const state = { ws: "connecting", ice: "new", input: "waiting", control: "waiting" };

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
    window[dc.label + "Channel"] = dc; // window.inputChannel, window.controlChannel
    dc.onopen = () => { state[dc.label] = "open"; showStatus(); };
    dc.onclose = () => { state[dc.label] = "closed"; showStatus(); };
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
  window.pc = pc; // for poking around in the console
}

// Keyboard: every key press goes to the game on the "input" channel. That
// channel drops late or lost messages rather than resending them, so each
// event carries every key held down after it, and while any key is held the
// list is sent again every 100ms: a lost key-up is fixed by the next message.
const sid = Math.random().toString(36).slice(2, 10); // tells this page load apart from others
let seq = 0;
const held = new Set();

function sendInput(event) {
  const dc = window.inputChannel;
  if (!dc || dc.readyState !== "open") return;
  dc.send(JSON.stringify({ sid, seq: ++seq, ...event, held: [...held], clientTs: performance.now() }));
}
window.sendInput = sendInput;

const SCROLL_KEYS = new Set(["ArrowUp", "ArrowDown", "ArrowLeft", "ArrowRight", "Space"]);
addEventListener("keydown", (e) => {
  if (SCROLL_KEYS.has(e.code)) e.preventDefault(); // the page must not scroll
  // Auto-repeat adds nothing (held keys are resent anyway), and shortcuts
  // such as Ctrl+R belong to the browser.
  if (e.repeat || e.ctrlKey || e.metaKey || e.altKey) return;
  held.add(e.code);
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

showStatus();
connect();
