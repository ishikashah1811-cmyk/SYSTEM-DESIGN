# StreamLab: Low-Latency Game Streaming over WebRTC with Adaptive Bitrate

A mini cloud-gaming streamer. A server captures a game window, encodes it with NVENC (H.264), and streams it over WebRTC to a browser. The browser sends keyboard/mouse input back over an unreliable DataChannel. A live overlay shows network and latency metrics, and the server adapts quality when the network degrades. The project ends with benchmarks (fixed vs adaptive bitrate under packet loss and delay).

- **Developer:** solo
- **Deadline:** 4 days
- **Dev machine:** Windows, NVIDIA RTX GPU (NVENC available)
- **Resume goal:** "Built a low-latency game streaming system over WebRTC with adaptive bitrate; reduced stall rate by X% under Y% packet loss."

---

## 1. Decisions (locked)

| Area | Choice |
|---|---|
| Server language | Go 1.22+ with `pion/webrtc` v4 |
| Capture + encode | `ffmpeg` subprocess: `gdigrab` -> `h264_nvenc` -> RTP over local UDP |
| Transport | WebRTC (video track + DataChannels) |
| Stream source | Custom test game (Pygame), captured as a window |
| Client | Plain HTML/JS/CSS, no framework |
| Charts | uPlot |
| ABR | Rule-based tier controller (server side) |
| Network impairment | **Clumsy** (Windows tool). `tc netem` is NOT used because this is Windows. |
| Benchmarks | Python scripts + matplotlib |
| Deploy | Local only. Cloud deploy is stretch. |

Do not change these without asking the developer.

---

## 2. Architecture

```
 +-------------+   window capture   +--------------------+   RTP/UDP    +----------------------+
 | Test Game   | -----------------> | ffmpeg (gdigrab +  | -----------> | Go Server            |
 | (Pygame)    |                    | h264_nvenc)        | 127.0.0.1    |  - Signaling (WS)    |
 |             | <---- UDP input -- |                    |              |  - RTP forwarder     |
 +-------------+   (127.0.0.1:9000) +--------------------+              |  - Input relay       |
                                                                        |  - ABR controller    |
                                                                        |  - ffmpeg manager    |
                                                                        +----------+-----------+
                                                                                   | WebRTC
                                                              video track (H.264)  | DataChannel "input" (unordered, unreliable)
                                                                                   | DataChannel "control" (reliable: stats, tier changes)
                                                                        +----------v-----------+
                                                                        | Browser Client       |
                                                                        |  - <video> playback  |
                                                                        |  - Input capture     |
                                                                        |  - getStats() poller |
                                                                        |  - Latency probe     |
                                                                        |  - Overlay dashboard |
                                                                        +----------------------+
```

---

## 3. Repo Structure

```
streamlab/
├── README.md
├── go.mod
├── cmd/
│   └── server/main.go              # wires modules together
├── internal/
│   ├── signaling/                  # M1
│   ├── encoder/                    # M2
│   ├── media/                      # M3
│   ├── input/                      # M4
│   └── abr/                        # M7
├── game/                           # M5
│   └── game.py
├── web/                            # M6 + M8
│   ├── index.html
│   ├── app.js
│   ├── metrics.js
│   ├── latency-probe.js
│   ├── overlay.js
│   └── vendor/uPlot.*
├── bench/                          # M9
│   ├── run_benchmark.py
│   ├── plot.py
│   ├── scenarios.json
│   └── results/
└── docs/
    ├── architecture.png
    └── demo.mp4
```

---

## 4. Modules

Each module has a clear interface so it can be built and tested independently.

### M1: Signaling (`internal/signaling`)
- WebSocket endpoint `/ws`; static file server for `web/`.
- Handles SDP offer/answer and ICE candidates (trickle ICE).
- Creates the Pion `PeerConnection`, attaches the video track from M3, and creates DataChannels `input` and `control`.
- **Interface:** `func NewServer(cfg Config, media *media.Pipeline, input *input.Relay, abr *abr.Controller) *Server`
- **Done when:** browser connects, ICE reaches `connected`, and both DataChannels open.

### M2: Capture and Encode (`internal/encoder`)
- Spawns and supervises the `ffmpeg` process (start, stop, restart with new params).
- Defines **quality tiers** (see section 6) as ffmpeg argument presets.
- Captures with `-f gdigrab -i title=StreamLab Game`, encodes with `h264_nvenc`, outputs RTP to `rtp://127.0.0.1:5004`.
- Required encoder flags: low-latency tune (`-tune ll` / `-preset p1`), no B-frames, short GOP (about 1 second), repeat SPS/PPS on keyframes (`-bsf:v dump_extra` or `-forced-idr 1`), zero-latency capture options.
- **Interface:** `Start(tier Tier) error`, `Restart(tier Tier) error`, `Stop()`, `CurrentTier() Tier`
- **Done when:** ffmpeg runs, and `ffplay rtp://...` (with an SDP file) shows the game.

### M3: Media Pipeline (`internal/media`)
- Listens on UDP `127.0.0.1:5004`, reads RTP packets from ffmpeg, writes them to a Pion `TrackLocalStaticRTP` (H.264).
- **Must rewrite sequence numbers and timestamps** so they stay continuous across ffmpeg restarts (tier switches). Otherwise the browser drops the stream.
- Handles RTCP feedback: respond to PLI/FIR by asking the encoder for a keyframe (restart or signal), and keep NACK interceptors enabled.
- **Interface:** `NewPipeline(port int) *Pipeline`, `Track() *webrtc.TrackLocalStaticRTP`, `RequestKeyframe()`
- **Done when:** the browser `<video>` plays the stream continuously, even after an ffmpeg restart.

### M4: Input Relay (`internal/input`)
- Receives input events from the `input` DataChannel (JSON or compact binary): `{seq, type, key/button, x, y, clientTs}`.
- Forwards to the game over local UDP `127.0.0.1:9000`.
- Logs per-event server receive time for analysis.
- **Interface:** `NewRelay(gameAddr string) *Relay`, `Handle(msg []byte)` (plus `SetLog(w)` for the per-event CSV, server flag `-inputlog`)
- Event JSON: `{"sid", "seq", "type", "key", "held", "x", "y", "button", "flaps", "clientTs"}`; the relay adds `serverTs`. `key` is the browser's `KeyboardEvent.code`. `held` lists every key held after the event, and the browser repeats it every 100 ms while keys are held, so a lost key-up is fixed by the next message. `flaps` is the page's running count of flap presses, so a lost key-down is made up by the next message that arrives. Events older than one already forwarded (by `seq`, per page load `sid`) are dropped.
- **Done when:** pressing Space in the browser flaps the glider in the game.

### M5: Test Game (`game/game.py`)
- Pygame window titled exactly `StreamLab Game`, 1280x720, targets 60 FPS.
- The game is **Glide**, a one-button flyer: Space, ArrowUp, W or a left click flaps the glider up, gravity pulls it down, and it flies through gaps in walls that scroll in from the right. Hitting a wall or the floor ends the run; a new one starts after 1s.
- Visuals: the glider and its trail, scrolling walls and grid (so compression and loss artifacts are visible), the score, and an on-screen frame counter.
- **Autopilot:** after 5s with no flap the game flies itself, so the stream keeps moving during benchmarks. Any flap hands it back to the player.
- Listens on UDP `127.0.0.1:9000` for input events (non-blocking).
- **Latency marker:** on a designated "probe key" press (`P`), a fixed-position high-contrast square (e.g. top-left 64x64) flips color (black <-> white). The client detects this flip in the video to measure input-to-photon latency.
- **Done when:** playable locally with the keyboard, and reacts to UDP input.

### M6: Client Core and Metrics (`web/app.js`, `web/metrics.js`, `web/latency-probe.js`)
- WebRTC connection setup against M1. Captures keyboard/mouse (including pointer lock if needed) and sends over the `input` channel (`ordered: false, maxRetransmits: 0`).
- **Metrics collector:** polls `RTCPeerConnection.getStats()` every 1s and extracts: RTT, jitter, packets lost / loss %, inbound bitrate, FPS (`framesPerSecond` / `framesDecoded` delta), resolution, freeze count and total freeze duration, decode time.
- Sends a compact stats report to the server on the `control` channel every 1s (feeds the ABR): `{"type":"stats","rtt","jitter","loss","kbps","fps","w","h","freezes","freezeMs","decode","i2p"}` (times in ms, `loss` in %, `freezes` = new freezes in the last second, `i2p` = median probe latency or null). The server tells the page about tier changes with `{"type":"tier","name","width","height","fps","bitrate"}`.
- **Latency probe:** on probe-key `keydown`, record `t0 = performance.now()`. Use `requestVideoFrameCallback` to draw frames to a hidden canvas, sample the marker region, and when the color flips, compute `input-to-photon = now - t0`. Keep a rolling list (median, p95).
- **Done when:** all metrics are readable in the console and the latency probe reports plausible numbers (expect 30-150 ms locally).

### M7: ABR Controller (`internal/abr`)
- Receives client stats from the `control` channel.
- Maintains a current tier and decides step up / step down (see section 6).
- On decision: calls `encoder.Restart(newTier)`, notifies the client over `control` (so the overlay shows the tier), and logs the event.
- Includes a **mode switch**: `adaptive` | `fixed:<tier>` for benchmarking.
- **Interface:** `NewController(enc *encoder.Manager, mode Mode) *Controller`, `OnStats(s ClientStats)` (plus `ParseMode`, `OnTierChange(f)` which the signaling server uses to tell every browser, `Tier()`, `SetMode(m)` which the benchmarks use to switch mode and start again at the mode's first tier, and `SetLog(w)` for a per-report decision CSV, server flag `-abrlog`). Server flag `-mode adaptive` (default) or `-mode fixed:T4` / `fixed:high` / `fixed:low`.
- After a tier change the next 2 reports are skipped: they still cover the old tier and the switch itself, which can show as a short freeze and must not trigger another step down.
- **Done when:** under Clumsy loss the tier visibly steps down, and recovers after the network is clean for the hold time.

### M8: Dashboard Overlay (`web/overlay.js`, `web/index.html`)
- Toggleable overlay (the backquote key, `` ` ``) on top of the video.
- Live uPlot charts (last 60s): RTT, jitter, loss %, bitrate, FPS, input-to-photon latency. A text readout shows current tier and resolution, and tier-change events appear as markers.
- Clean dark UI, readable at a glance (the developer is a UI/UX designer, so make it look good).
- **Done when:** overlay updates in real time without hurting playback performance.

### M9: Benchmark Harness (`bench/`)
- `scenarios.json` defines scenarios: clean, 3% loss, 8% loss, +100 ms round trip, a 3 Mbps cap, and 3% loss with +100 ms, each run for both `fixed:high` and `adaptive` modes (90s per run).
- Clumsy is configured manually: `run_benchmark.py` says what to set for each scenario and when to press Clumsy's Stop and Start. With `--netsim` the server's simulator sets the network instead (start the server with `-netsim "loss=0"`).
- Every run starts the same way: clean network, `POST /bench/mode` (the mode's first tier, a fresh stream), 5s warm-up, then the scenario's network and `POST /bench/start` (`name`, `seconds`). The server tells the page on `control` (`{"type":"bench","name","seconds","mode"}`); a page opened with `?bench=1` records one row a second (`web/bench.js`) and POSTs the CSV to `/bench/result?name=...`, which the server saves as `bench/results/<scenario>_<mode>.csv` (flag `-benchdir`). `run_benchmark.py` fetches it with `GET /bench/result?name=...` and prints a summary line.
- CSV columns: `t_s, tier, width, height, fps, frames_shown, stalls, stall_ms, kbps, rtt_ms, jitter_ms, jitter_buffer_ms, loss_pct, packets_lost, freezes, freeze_ms, decode_ms, frames_dropped, nacks, plis, probe_ms, probes_lost`. **Stalls** are measured by the page from the frames it shows: a gap over 200 ms between frames is a stall, and the whole gap counts; a stall still going on counts as it goes. The browser's own `freezes` only count a freeze once it is over, so a run that ends frozen would look clean by them.
- `plot.py` (matplotlib, imported only for the graphs) reads `bench/results/<scenario>_<mode>.csv` in `scenarios.json` order and writes next to them: `stalls.png` (share of time stalled, fixed vs adaptive bars per scenario), `latency.png` (input-to-photon p95, same layout), `bitrate.png` (bitrate over time, one panel per scenario), `tiers.png` (the adaptive runs' tier over time, stalled seconds shaded), `summary.csv` (one row per run) and `summary.md` (the same as a table, plus the stall reduction per scenario). `--results DIR` reads another folder.
- **Done when:** `bench/results/` has CSVs and PNG graphs for all scenarios.

### M10: Docs and Demo
- Architecture diagram (`docs/architecture.png`), results section in this README with graphs, and a 60-90s demo video (normal -> loss injected -> adaptation -> recovery, with overlay visible).

---

## 5. Four-Day Plan

### Day 1: One-way stream working
Modules: M1, M2, M3 (basic), M5 (basic version)
- [x] Install Go 1.22+, ffmpeg (full build), Clumsy, Python 3 + pygame. Confirm `ffmpeg -encoders | findstr nvenc` lists `h264_nvenc`. (Clumsy in the end not used: see Day 3.)
- [x] Init repo, `go mod init`, add `pion/webrtc/v4` and `gorilla/websocket` (or `nhooyr.io/websocket`).
- [x] M5: basic Pygame game (moving objects, window titled `StreamLab Game`).
- [x] M2: ffmpeg manager with one default tier.
- [x] M3: UDP RTP listener -> `TrackLocalStaticRTP`.
- [x] M1: signaling server + minimal `index.html` with `<video>`.
- **Acceptance:** game window appears live in the browser. Document the end-to-end startup steps.

### Day 2: Input + metrics + overlay
Modules: M4, M5 (complete), M6, M8
- [x] M4 + M5: input DataChannel -> UDP -> game. Add the latency marker square.
- [x] M6: `getStats()` collector, input capture, latency probe.
- [x] M8: overlay with uPlot charts and tier text.
- [x] Verify input-to-photon latency numbers look sane.
- **Acceptance:** play the game from the browser, and the overlay shows live RTT / jitter / loss / bitrate / FPS / input latency.

### Day 3: Adaptive bitrate
Modules: M2 (tiers), M3 (continuity across restarts), M7
- [x] Define tiers in M2 and make restart seamless (continuous RTP seq/timestamps, keyframe on restart).
- [x] `control` channel: client -> server stats every 1s, server -> client tier notifications.
- [x] M7: rule-based controller with hysteresis and hold timers.
- [x] Test with Clumsy: 3% loss, 8% loss, 100ms delay, bandwidth throttle. (Done with `-netsim` instead of Clumsy: see PROGRESS.md, Day 3.)
- **Acceptance:** stream degrades gracefully under impairment and recovers when it is removed, with no permanent freeze. If live restart proves unstable, fall back to a simpler 3-tier version and note it.

### Day 4: Benchmarks, docs, demo
Modules: M9, M10
- [x] Add `?bench=1` mode and CSV logging.
- [x] Run all scenarios for fixed vs adaptive (about 90s each). Save CSVs. (Done with `--netsim` on the development machine. A laptop run is optional: `run_benchmark.py --netsim` needs no Clumsy.)
- [x] `plot.py` graphs.
- [ ] Write the results section with real numbers.
- [ ] Record a demo video. Finalize the README (setup, architecture diagram, results, limitations).
- **Acceptance:** public-ready repo with the results, graphs and a clear resume line backed by real numbers.

### Cut order if time runs short
1. Overlay polish (keep a plain text readout)
2. Fewer benchmark scenarios (keep: 0% / 3% / 8% loss)
3. Fewer tiers (3 instead of 5)
4. Never cut: M9 benchmarks. They are the point of the project.

### Stretch (only if everything is done)
Gamepad support, QUIC/WebTransport comparison, cloud deploy with coturn, PID-style bitrate controller, Grafana dashboard.

---

## 6. ABR Spec

**Tiers** (tune bitrates after testing):

| Tier | Resolution | FPS | Video bitrate |
|---|---|---|---|
| T4 (high) | 1280x720 | 60 | 6 Mbps |
| T3 | 1280x720 | 60 | 3.5 Mbps |
| T2 | 960x540 | 45 | 2 Mbps |
| T1 | 640x360 | 30 | 1 Mbps |
| T0 (min) | 480x270 | 30 | 0.5 Mbps |

**Rules (evaluated once per second on a smoothed window of the last 3 stats samples):**
- **Step down one tier** if `loss > 3%` OR `rtt > 150 ms` OR `freeze detected in last 3s`.
- **Step down two tiers** if `loss > 10%`.
- **Step up one tier** only if `loss < 1%` AND `rtt < 80 ms` AND the tier has been stable for at least 10s (since last change).
- Minimum 5s between any two tier changes (avoid oscillation).
- After a step down, block step ups for 15s.
- Log every decision with the metrics that triggered it.

---

## 7. Metrics Reference

| Metric | Source |
|---|---|
| RTT | `candidate-pair.currentRoundTripTime` |
| Jitter | `inbound-rtp.jitter` |
| Packet loss % | `packetsLost / (packetsLost + packetsReceived)` over the interval |
| Bitrate | `bytesReceived` delta per second |
| FPS | `framesPerSecond` or `framesDecoded` delta |
| Resolution | `frameWidth`, `frameHeight` |
| Freezes | `freezeCount`, `totalFreezesDuration` |
| Decode time | `totalDecodeTime` delta / `framesDecoded` delta |
| **Input-to-photon latency** | Custom latency probe (M6) |

---

## 8. Setup (Windows)

```powershell
# prerequisites
winget install GoLang.Go
winget install Gyan.FFmpeg          # or a full build with NVENC
pip install pygame matplotlib pandas
# install Clumsy from https://jagt.github.io/clumsy/

# verify NVENC
ffmpeg -encoders | findstr nvenc

# run, from the streamlab folder, in two terminals
python game/game.py          # terminal 1: keep the game window visible (not minimized)
go run ./cmd/server          # terminal 2
# open http://localhost:8080 in Chrome or Edge (Chromium builds without H.264 cannot play it)
```

Startup order does not matter: the server keeps restarting ffmpeg until the game window exists. The status line under the video should read `ws: open  ice: connected  input: open  control: open`.

In the browser: click the page, then Space, ArrowUp, W or a left click flaps the glider, **P** measures input-to-photon latency (or use the overlay's buttons; `?autoprobe=2000` probes every 2s), and **`** (backquote) shows or hides the overlay. Everything is also in the browser console under `streamlab` (for example `streamlab.metrics.latest`, `streamlab.probe.summary()`).

Server flags: `-source test` streams ffmpeg's test pattern instead of the game (`-source x11` captures an X11 screen on Linux), `-codec libx264` encodes on the CPU (no NVIDIA GPU), `-tier T0`..`T4` picks the quality (default T4), `-addr` and `-web` change where the page is served from. Stop with Ctrl+C.

Server flags for day 3: `-mode adaptive|fixed:<tier>`, `-abrlog abr.csv` (every ABR decision), `-iceport 50000` (the one UDP port all WebRTC traffic uses), `-netsim "loss=8"` (a built-in bad network: `loss=<percent>` each way, `delay=<duration>` and `rate=<kbps or Nmbps>` on what the server sends; changeable while running with `curl -d "loss=0" http://localhost:8080/netsim`; for testing, and a fallback if Clumsy cannot catch the traffic).

Benchmarks (day 4), from the streamlab folder: run the game and the server as above (add `-netsim "loss=0"` for `--netsim`), open `http://localhost:8080/?bench=1` in Chrome and keep that tab in front, then `python bench/run_benchmark.py` (Clumsy) or `python bench/run_benchmark.py --netsim`. `--only loss3 bw3` and `--seconds 30` run less. Results land in `bench/results/`. Then `python bench/plot.py` writes the graphs and `summary.md` there. Tests: `python -m unittest discover -s bench`.

**Clumsy usage:** all WebRTC traffic uses UDP port 50000, so use the filter `udp.SrcPort == 50000 or udp.DstPort == 50000`, then enable Lag / Drop / Bandwidth as per the scenario (tick both Inbound and Outbound). Note: since traffic is on localhost, make sure Clumsy's filter actually matches the WebRTC UDP traffic (check ports in Chrome's `chrome://webrtc-internals`).

---

## 9. Known Gotchas

- Pion's `TrackLocalStaticRTP` does not fix sequence numbers or timestamps. Rewrite them in M3 so tier switches stay seamless.
- Browser needs SPS/PPS and an IDR keyframe after every ffmpeg restart. Use a short GOP and `forced-idr`, and ensure the first packets after restart contain parameter sets.
- Use H.264 profile/level the browser accepts: Constrained Baseline or Main, and match the SDP `profile-level-id` / `packetization-mode=1`.
- `gdigrab` captures by window title. Keep the title constant, and don't minimize the game window.
- Localhost traffic can bypass Clumsy if the filter is wrong. Verify impairment actually takes effect (loss shows in `getStats()`).
- Disable browser power-saving or throttling of background tabs during benchmarks. Keep the stream tab focused.
- Input DataChannel must be `ordered: false, maxRetransmits: 0`. Old input is useless. A lost message is made up by the next one: it carries the held keys and the flap count.
- `-netsim` must not wrap the ICE agent's mDNS socket (port 5353): Pion's mDNS reader needs a real `*net.UDPConn`, and with a wrapper it spun forever and the server hung on Ctrl+C.
- The browser's loss % only counts packets it never got back. NACK retransmissions recover most network loss, so at 8% network loss the reported loss stays under 1% and freezes, not loss, trigger the step downs (measured with `-netsim`).

---

## 10. Instructions for Claude Code

1. Build **module by module** in the order of the day plan. Don't jump ahead.
2. After each module, run it or test it, then **commit** with a clear message (`feat(M3): rtp forwarder with seq rewrite`).
3. Respect the interfaces in section 4. If you must change one, update this README.
4. Keep code simple and readable. Favor working end-to-end over abstraction.
5. Check each module's **"Done when"** criterion before moving on, and report what you verified.
6. Don't change the locked decisions (section 1) without asking.
7. When blocked on something that needs the developer (installing tools, running Clumsy, GPU specifics), say exactly what is needed.
8. At the end of each day, update a `PROGRESS.md` with what is done, what is broken, and what is next.
