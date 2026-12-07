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

## Next: Day 2 (input + metrics + overlay)
1. M4 + M5: input DataChannel -> UDP 127.0.0.1:9000 -> game. Add the latency marker square.
2. M6: getStats() collector, input capture, latency probe.
3. M8: overlay with uPlot charts and tier text.
