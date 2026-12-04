// Command server runs one raftkv node. It reads its settings from
// environment variables: see internal/config.
package main

import (
	"log"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/app"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/raftkv/internal/config"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(app.Run(cfg))
}
