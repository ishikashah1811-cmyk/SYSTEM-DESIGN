// Command server runs StreamLab: ffmpeg captures the game window and sends it
// as RTP to 127.0.0.1:5004, the media pipeline forwards it to WebRTC, and the
// signaling server connects browsers to it at http://localhost:8080. Key
// presses from the browser go to the game over UDP 127.0.0.1:9000.
//
// Run it from the streamlab folder, so it finds web/.
package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/encoder"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/input"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/media"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/signaling"
)

func main() {
	tierName := flag.String("tier", encoder.Highest.Name, "quality tier to encode at, T0 to T4")
	source := flag.String("source", encoder.SourceWindow, `"window" to capture the game, "test" for a test pattern, "x11" for the X11 screen (Linux)`)
	codec := flag.String("codec", "h264_nvenc", `"h264_nvenc" (GPU) or "libx264" (CPU)`)
	addr := flag.String("addr", "127.0.0.1:8080", "where to serve the page")
	web := flag.String("web", "web", "folder with the browser client")
	gameAddr := flag.String("game", "127.0.0.1:9000", "where the game listens for input")
	inputLog := flag.String("inputlog", "", "write every input event to this CSV file, for analysis")
	flag.Parse()

	tier, ok := encoder.TierByName(*tierName)
	if !ok {
		log.Fatalf("no tier %q: use T0 to T4", *tierName)
	}
	if _, err := os.Stat(filepath.Join(*web, "index.html")); err != nil {
		log.Fatalf("no %s: run the server from the streamlab folder, or pass -web", filepath.Join(*web, "index.html"))
	}

	// The pipeline listens before ffmpeg starts, so the first keyframe is
	// not lost.
	pipe := media.NewPipeline(5004)
	if err := pipe.Start(); err != nil {
		log.Fatal(err)
	}
	enc := encoder.NewManager(encoder.Config{Source: *source, Codec: *codec})
	// If a browser keeps asking for a keyframe and none comes, restarting
	// ffmpeg makes one: a new ffmpeg starts with a keyframe.
	pipe.SetKeyframeRequester(func() { enc.Restart(enc.CurrentTier()) })
	if err := enc.Start(tier); err != nil {
		log.Fatal(err)
	}

	relay := input.NewRelay(*gameAddr)
	if *inputLog != "" {
		f, err := os.Create(*inputLog)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		relay.SetLog(f)
	}

	srv := signaling.NewServer(signaling.Config{Addr: *addr, WebDir: *web}, pipe, relay, nil)
	go func() {
		if err := srv.ListenAndServe(); err != nil {
			log.Fatal(err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop
	log.Print("stopping")
	srv.Close()
	enc.Stop()
	pipe.Close()
	relay.Close()
	log.Printf("video: %+v", pipe.Stats())
	log.Printf("input: %+v", relay.Stats())
}
