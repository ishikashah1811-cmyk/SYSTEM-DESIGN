package signaling

// Benchmark runs (README M9). bench/run_benchmark.py drives them over HTTP:
//
//	POST /bench/mode   mode=adaptive
//	    switches the ABR mode and starts again at the mode's first tier,
//	    with a fresh stream, so every run starts the same way;
//	POST /bench/start  name=loss3_adaptive&seconds=90
//	    tells every browser to record. A page opened with ?bench=1 records
//	    one row of stats a second, then sends them back:
//	POST /bench/result?name=loss3_adaptive  (the CSV)
//	    saves them as <BenchDir>/loss3_adaptive.csv
//	GET  /bench/result?name=loss3_adaptive
//	    returns the CSV, or 404 until it has arrived.

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/abr"
)

// benchMessage tells the browsers to record a run:
//
//	{"type":"bench","name":"loss3_adaptive","seconds":90,"mode":"adaptive"}
type benchMessage struct {
	Type    string `json:"type"`
	Name    string `json:"name"`
	Seconds int    `json:"seconds"`
	Mode    string `json:"mode"`
}

// benchName is what a run may be called: it becomes a file name.
var benchName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$`)

const maxBenchCSV = 10 << 20 // bytes; a 90s run is about 20 KB

func (s *Server) benchFile(name string) string {
	return filepath.Join(s.cfg.BenchDir, name+".csv")
}

func (s *Server) serveBenchMode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	mode, err := abr.ParseMode(r.FormValue("mode"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.abr == nil {
		http.Error(w, "this server has no ABR controller", http.StatusServiceUnavailable)
		return
	}
	if err := s.abr.SetMode(mode); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	fmt.Fprintf(w, "mode %s, starting at %s\n", mode, abr.StartTier(mode).Name)
}

func (s *Server) serveBenchStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "use POST", http.StatusMethodNotAllowed)
		return
	}
	name := r.FormValue("name")
	if !benchName.MatchString(name) {
		http.Error(w, "name: letters, digits, '_', '-' and '.' only", http.StatusBadRequest)
		return
	}
	seconds, err := strconv.Atoi(r.FormValue("seconds"))
	if err != nil || seconds < 1 || seconds > 3600 {
		http.Error(w, "seconds: 1 to 3600", http.StatusBadRequest)
		return
	}
	if s.abr == nil {
		http.Error(w, "this server has no ABR controller", http.StatusServiceUnavailable)
		return
	}
	if s.openControls() == 0 {
		http.Error(w, "no browser is connected: open the page with ?bench=1", http.StatusConflict)
		return
	}
	// An old result of the same name would look like this run's.
	if err := os.Remove(s.benchFile(name)); err != nil && !os.IsNotExist(err) {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	mode := s.abr.Mode()
	msg, _ := json.Marshal(benchMessage{"bench", name, seconds, mode.String()})
	n := s.broadcast(string(msg))
	log.Printf("bench: %s started: %s for %ds, %d browser(s) told", name, mode, seconds, n)
	fmt.Fprintf(w, "started %s: %s for %ds; %d browser(s) told\n", name, mode, seconds, n)
}

func (s *Server) serveBenchResult(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	if !benchName.MatchString(name) {
		http.Error(w, "name: letters, digits, '_', '-' and '.' only", http.StatusBadRequest)
		return
	}
	path := s.benchFile(name)
	switch r.Method {
	case http.MethodGet:
		data, err := os.ReadFile(path)
		if err != nil {
			http.Error(w, "no result yet", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/csv")
		w.Write(data)
	case http.MethodPost:
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBenchCSV))
		if err != nil {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		// Write a temporary file and rename it, so a GET never sees half.
		if err := os.MkdirAll(s.cfg.BenchDir, 0o755); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		tmp := path + ".part"
		if err := os.WriteFile(tmp, data, 0o644); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := os.Rename(tmp, path); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		log.Printf("bench: %s saved to %s (%d bytes)", name, path, len(data))
		fmt.Fprintf(w, "saved %s\n", path)
	default:
		http.Error(w, "use GET or POST", http.StatusMethodNotAllowed)
	}
}
