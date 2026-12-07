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

showStatus();
connect();
