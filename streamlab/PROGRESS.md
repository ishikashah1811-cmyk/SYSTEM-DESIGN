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

## Day 2: input + metrics + overlay (done; waiting for the laptop check)

**Acceptance:** play the game from the browser, with the overlay showing live RTT / jitter / loss / bitrate / FPS / input latency. Checked here end to end: the real game on a virtual X screen (Xvfb), captured with `-source x11`, CPU encoder (libx264), headless Chromium. Still to check on the laptop (gdigrab + NVENC + Chrome).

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

## Next: Day 3 (adaptive bitrate)
1. Server side of the "control" channel: read stats, send tier messages.
2. M7: rule-based ABR controller with hysteresis and hold timers.
3. Tune tiers; Clumsy scenarios (needs Clumsy installed on the laptop).
