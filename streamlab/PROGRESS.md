# StreamLab Progress

## Day 1: one-way stream (done)

**Acceptance met:** the game window plays live in the browser (checked on the developer's laptop: RTX 3050, h264_nvenc, Chrome). Startup steps are in README section 8.

### Done
| Module | What | How it was checked |
|---|---|---|
| M5 basic | Pygame game "StreamLab Game", 1280x720 @ 60 fps: player square (arrows/WASD), bouncing orbs, scrolling grid, frame counter | 4 unit tests (headless); played on the laptop |
| M2 | ffmpeg manager: gdigrab -> h264_nvenc (Constrained Baseline, yuv420p, GOP 1s, no B-frames) -> RTP 127.0.0.1:5004. Five tiers T0-T4, default T4. Restarts ffmpeg if it exits; Restart(tier) swaps it | 7 tests, incl. real ffmpeg (libx264): every keyframe comes with SPS/PPS, also after Restart; ffplay showed the game on the laptop |
| M3 | RTP forwarder: UDP 5004 -> Pion TrackLocalStaticRTP. Rewrites sequence numbers and timestamps so ffmpeg restarts are seamless; PLI/FIR -> keyframe request (restart only if no keyframe for 2s) | 5 tests, incl. a real ffmpeg restart; headless Chromium kept playing after ffmpeg was killed (about 1s pause, 0 lost packets) |
| M1 | Signaling: WebSocket /ws (server offers, trickle ICE both ways), serves web/. DataChannels "input" (unordered, maxRetransmits 0) and "control" (reliable). Minimal index.html + app.js with a status line | 3 tests with a Pion "browser"; headless Chromium: ICE connected, both channels open, 1280x720 @ 60 fps decoded |

### Broken or open
- The game window must stay visible: minimized, gdigrab fails ("Invalid properties"). If the browser covers it, the stream shows the browser. The server now says so in its log.
- ffplay reported dropped frames during the M2 check. Check the real frame rate in the browser's getStats in M6.
- input.Relay and abr.Controller are empty placeholders (M4, M7), so NewServer has its documented signature already.
- Clumsy is not installed or tried yet (needed on day 3).

## Day 2: input + metrics + overlay (done)

**Acceptance:** play the game from the browser, with the overlay showing live RTT / jitter / loss / bitrate / FPS / input latency. Checked on the developer's laptop (gdigrab + NVENC + Chrome): everything works. Also checked here end to end: the real game on a virtual X screen (Xvfb), captured with `-source x11`, CPU encoder (libx264), headless Chromium.

### Done
| Module | What | How it was checked |
|---|---|---|
| M4 | Input relay: JSON events from the "input" channel -> UDP 127.0.0.1:9000. Adds serverTs, drops events older than one already forwarded (per page load), optional CSV log (`-inputlog`) | 3 tests + a test through a real WebRTC connection |
| M5 complete | The game reads UDP input (non-blocking): held keys move the player (let go after 0.5s of silence), a left click moves it to the mouse, P flips the 64x64 latency marker (top-left, always on top). Frame counter moved to the bottom-left | 10 tests; holding ArrowRight 1s in Chromium moved the real game's player 420 px |
| M6 | metrics.js (getStats every 1s: RTT, jitter, jitter buffer, loss %, bitrate, FPS, resolution, freezes, decode time, NACK/PLI), stats report to the server on "control" every 1s, keyboard + mouse input, latency-probe.js (requestVideoFrameCallback, samples the marker, median/p95, auto mode) | Chromium: all metrics filled in, no page errors, 1 report a second |
| M8 | overlay.js: six uPlot charts of the last 60s (RTT, jitter, loss, bitrate, FPS, input-to-photon), readout, tier line and tier-change markers, probe buttons; ` toggles it | Screenshots; a simulated tier change draws its marker |

### Measured here (not the laptop)
| Tier | Video | Input-to-photon median / p95 | Probes lost |
|---|---|---|---|
| T4 | 1280x720 @ 60 fps, 6.0 Mbps | 57 / 73 ms | 0 of 14 |
| T0 | 480x270 @ 30 fps, 0.48 Mbps | 59 / 59 ms | 0 of 11 |

Of that, input -> game -> capture -> encode -> network (until the frame arrives) took a median 22 ms at T4 and 34 ms at T0 (one frame lasts twice as long at 30 fps); the rest is the jitter buffer, decoding and display. Within the README's 30-150 ms.

### Broken or open
- The tier line says "tier –" until the server reports tiers (M7, day 3).
- The server receives the stats reports but does nothing with them yet (M7).
- Pointer lock is not used: the game has no mouse-look, so it is not needed.

## Day 3: adaptive bitrate (done)

**Acceptance:** the stream degrades gracefully under impairment and recovers when it is removed, with no permanent freeze. Checked here with real packet loss from the built-in network simulator (`-netsim`), the real game on Xvfb and Chromium. Clumsy was skipped (the developer's choice): the 4 rounds it was planned for were run with `-netsim` instead (below).

### Done
| Part | What | How it was checked |
|---|---|---|
| M7 | `internal/abr`: rules of README section 6 on the last 3 reports (averaged loss and RTT, freezes), 5s between changes, 10s stable before a step up, 15s no step up after a step down; skips the 2 reports after a change; `adaptive` / `fixed:<tier>` modes; decision CSV (`-abrlog`) | 12 tests with a fake clock and encoder |
| control channel | Browser -> server stats every 1s go to the controller; server -> browser `{"type":"tier",...}` on open and on every change, shown in the overlay with markers | Test with real ffmpeg: 15% loss reports -> T3 to T1, the browser is told, video carries on. A test makes sure the messages are text (they were binary at first, which browsers cannot parse) |
| Fixed WebRTC port | All WebRTC traffic on UDP 50000 (`-iceport`), so Clumsy can filter on one port | Test: two browsers, both on the one port |
| netsim | `internal/netsim`: the server's WebRTC socket drops (both ways) and delays (sent) packets; change it at /netsim while running. A development aid; benchmarks still use Clumsy | 5 tests |
| Seamless switch | Sequence numbers and timestamps already continuous (M3); each new ffmpeg starts with SPS/PPS/IDR (M2) | Chromium: largest frame gap at a switch about 120 ms (normal about 50 ms), no freeze counted |

### Measured here: 8% loss each way, then clean (Chromium, libx264, Xvfb)
| Time | Network | Tier | Why |
|---|---|---|---|
| 0-11s | clean | T4 (6 Mbps) | |
| +12s | 8% loss | T3 | 1 freeze in the last 3s |
| +20s | 8% loss | T2 | 2 freezes |
| +25s | 8% loss | T1 | 1 freeze |
| +37s | 8% loss | T0 (0.5 Mbps) | 1 freeze |
| +52s | clean since +46s | T1 | clean, 15s after the last step down |
| +63s, +74s, +84s | clean | T2, T3, T4 | one tier per 10s |

6 freezes in total, all during the loss; none after it. Reported loss stayed at 0-0.3%: NACK retransmissions recovered nearly all lost packets, so the freeze rule did the stepping down, not the loss rule.

### The 4 rounds planned for Clumsy, run here with `-netsim` (9 Dec)
Each round: bad network on, then off, then wait for T4. Adaptive mode, libx264, Xvfb, headless Chromium.

| Round | On for | Lowest tier | Freezes (time frozen, longest) | Back to T4 after it was turned off |
|---|---|---|---|---|
| 3% loss | 40s | T3 | 3 (0.7s, 0.25s) | 3s |
| 8% loss | 40s | T0 | 6 (1.6s, 0.45s) | 26s |
| 100 ms delay | 40s | T4 (no change: round trip under 150 ms) | 0 | stayed at T4 |
| 3 Mbps cap | 60s | T1 | 12 (12.7s, 5.1s) | 16s |

Passes the acceptance: every round stepped down (or rightly stayed), came back to T4 once the network was clean, and the video was moving at 1280x720 after each one; no page errors. Under the cap it went T4 -> T3 -> T1 -> T2 -> T3 -> T1 -> T2: the retry of T3 is the open item in Day 4.

### Broken or open
- Clumsy not used: skipped at the developer's choice. `-netsim` makes the same 4 bad networks.
- A switch costs one ffmpeg start (about 120 ms here; gdigrab + NVENC may take longer). If that counts as a freeze on the laptop, starting the new ffmpeg before stopping the old one would hide it.
- With several browsers, all their reports feed one controller (the encoder is shared).

## Change: new test game, Glide (done)

The developer asked for a one-button flying game instead of the square-and-orbs game. Everything the pipeline needs stays the same: window title, 1280x720 @ 60 fps, UDP input on 9000, the P latency marker, the frame counter.

### Done
| Part | What | How it was checked |
|---|---|---|
| Game | Glide: Space / ArrowUp / W / left click flaps, gravity pulls down, fly through gaps in scrolling walls, score and best score. Autopilot after 5s without a flap | 15 tests (headless); the autopilot flew 20 seeds x 3 frame rates x 120s with no crash |
| Lost presses | The browser sends a running flap count (`flaps`) in every input message; the game counts new flaps per page load (at most 3 per message), so a lost key-down is made up by the next message. The relay now passes `flaps` through | Relay and game tests; Chromium, 20 Space presses: 20/20 flaps clean, and 20/20 at 30% loss each way although only 13-14 key-downs arrived |
| Shutdown fix | With `-netsim`, Ctrl+C hung the server: netsim wrapped the mDNS socket, Pion's mDNS reader spun on it and never closed. netsim now leaves port 5353 alone | A test that failed before the fix (server must close within 5s); the e2e runs stop cleanly |

## Day 4: benchmarks, docs, demo (in progress)

### Done
| Part | What | How it was checked |
|---|---|---|
| Bench harness | `bench/scenarios.json` (6 scenarios x fixed:high / adaptive), `bench/run_benchmark.py` (Clumsy prompts, or `--netsim`), `/bench/mode`, `/bench/start`, `/bench/result` on the server, `web/bench.js` (`?bench=1`: one CSV row a second, saved in `bench/results/`) | Go tests (endpoints, `SetMode`), 4 Python tests; a real run here: 3 scenarios x 2 modes, 25s each |
| Stall measurement | The page counts stalls from the frames it shows (gap over 200 ms), including a stall still going on | The browser's own freeze count missed a run that was frozen to the end and gave its 28s freeze to the next run; with the page's count, fixed T4 under a 3 Mbps cap shows 98% stalled, as it was |
| netsim bandwidth cap | `rate=3mbps`: sent packets paced at the cap through a 200 ms queue, dropped when it is full; delayed packets now keep their order | 2 new tests |
| Graphs | `bench/plot.py`: `stalls.png`, `latency.png` (fixed vs adaptive per scenario), `bitrate.png`, `tiers.png` (over time), `summary.csv` / `summary.md`. `run_benchmark.py` now prints the same p95 as the summary | 3 new Python tests (7 in all); the graphs checked by eye |
| Full runs | All 6 scenarios x 2 modes, 90s each, with `--netsim` | Below |

### Measured here (netsim, libx264, Xvfb, headless Chromium; 90s runs)
| Scenario | Stalled: fixed T4 / adaptive | Stall reduction | Input-to-photon p95: fixed / adaptive | Adaptive bitrate (mean) |
|---|---|---|---|---|
| clean | 0% / 0% | - | 76 / 90 ms | 6.0 Mbps (stays T4) |
| 3% loss | 1.6% / 0.8% | 52% | 163 / 130 ms | 3.0 Mbps (down to T0, back up to T4) |
| 8% loss | 12.6% / 4.2% | 67% | 212 / 158 ms | 1.3 Mbps |
| +100 ms round trip | 0% / 0% | - | 171 / 184 ms | 6.0 Mbps (stays T4) |
| 3 Mbps cap | 98.4% / 20.3% | 79% | none got through / 228 ms | 1.5 Mbps |
| 3% loss, +100 ms | 5.9% / 1.3% | 78% | 334 / 300 ms | 0.9 Mbps |

Adaptive stalled 52-79% less in every impaired scenario that stalled, and kept input latency lower under loss. Delay alone causes no stalls, and adaptive rightly stays at T4 then. The two clean runs differ by 14 ms at p95 with the same settings, so latency differences of that size are noise. These are simulator numbers from this machine.

### Next
1. Decide where the README's numbers come from: these netsim runs, or the same runs on the laptop (`run_benchmark.py --netsim`, no Clumsy needed).
2. M10: architecture diagram, results section, demo video.

### Open
- Under the 3 Mbps cap, adaptive climbed back to T3 (3.5 Mbps, over the cap) twice and stalled each time (`tiers.png`): the step-up rule has no memory of a tier that just failed. A longer wait before retrying a tier that failed would fix it. Not changed yet: it would change the README's section 6 rules.
- The split picture on the laptop (3 bands from different moments): not seen on 9 Dec with either encoder (libx264 or NVENC). Kept here in case it comes back.
