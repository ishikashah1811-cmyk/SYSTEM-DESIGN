// Command server runs StreamLab. For now it runs the encoder only: ffmpeg
// captures the game window and sends it as RTP to 127.0.0.1:5004, where
// ffplay can show it (see -sdp).
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/encoder"
)

func main() {
	tierName := flag.String("tier", encoder.Highest.Name, "quality tier to encode at, T0 to T4")
	source := flag.String("source", encoder.SourceWindow, `"window" to capture the game, "test" for a test pattern`)
	codec := flag.String("codec", "h264_nvenc", `"h264_nvenc" (GPU) or "libx264" (CPU)`)
	sdp := flag.String("sdp", "stream.sdp", "write an SDP file here, for ffplay")
	flag.Parse()

	tier, ok := encoder.TierByName(*tierName)
	if !ok {
		log.Fatalf("no tier %q: use T0 to T4", *tierName)
	}
	enc := encoder.NewManager(encoder.Config{Source: *source, Codec: *codec, SDPFile: *sdp})
	if err := enc.Start(tier); err != nil {
		log.Fatal(err)
	}
	log.Printf("streaming to rtp://127.0.0.1:5004; watch it with: ffplay -protocol_whitelist file,udp,rtp -fflags nobuffer -flags low_delay -i %s", *sdp)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop
	log.Print("stopping")
	enc.Stop()
}
