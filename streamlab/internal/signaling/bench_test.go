package signaling

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/abr"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/encoder"
	"github.com/ishikashah1811-cmyk/SYSTEM-DESIGN/streamlab/internal/media"
)

// TestBenchRun goes through one benchmark run the way run_benchmark.py and
// the page do it: start, the browser is told, it sends its CSV back, and the
// CSV can be fetched.
func TestBenchRun(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg is not installed")
	}
	pipe := media.NewPipeline(0)
	if err := pipe.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pipe.Close)
	enc := encoder.NewManager(encoder.Config{
		Source: encoder.SourceTest,
		Codec:  "libx264",
		Output: fmt.Sprintf("rtp://127.0.0.1:%d", pipe.Port()),
		Log:    io.Discard,
	})
	t3, _ := encoder.TierByName("T3")
	if err := enc.Start(t3); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(enc.Stop)
	dir := filepath.Join(t.TempDir(), "results")
	srv := NewServer(Config{WebDir: t.TempDir(), BenchDir: dir, LoopbackOnly: true}, pipe, nil, abr.NewController(enc, abr.Mode{Adaptive: true}))
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(func() { srv.Close(); ts.Close() })

	post := func(path string, form url.Values) (int, string) {
		t.Helper()
		resp, err := http.PostForm(ts.URL+path, form)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	get := func(name string) (int, string) {
		t.Helper()
		resp, err := http.Get(ts.URL + "/bench/result?name=" + name)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	run := url.Values{"name": {"loss3_fixed-high"}, "seconds": {"90"}}

	// Nobody to record it yet.
	if code, body := post("/bench/start", run); code != http.StatusConflict {
		t.Fatalf("start with no browser: %d %s", code, body)
	}

	b := dial(t, ts)
	select {
	case <-b.channels["control"]:
	case <-time.After(10 * time.Second):
		t.Fatal("the control channel did not open")
	}
	if m := nextTier(t, b); m.Name != "T3" {
		t.Fatalf("first tier message %+v", m)
	}

	for _, bad := range []url.Values{
		{"name": {"../x"}, "seconds": {"9"}},
		{"name": {"a"}, "seconds": {"0"}},
	} {
		if code, body := post("/bench/start", bad); code != http.StatusBadRequest {
			t.Errorf("start %v: %d %s", bad, code, body)
		}
	}
	if code, body := post("/bench/mode", url.Values{"mode": {"fast"}}); code != http.StatusBadRequest {
		t.Errorf("mode fast: %d %s", code, body)
	}

	// The mode switch restarts at the fixed tier, and the browser hears it.
	if code, body := post("/bench/mode", url.Values{"mode": {"fixed:high"}}); code != http.StatusOK || body != "mode fixed:T4, starting at T4\n" {
		t.Fatalf("mode: %d %q", code, body)
	}
	if m := nextTier(t, b); m.Name != "T4" || m.Mode != "fixed:T4" || m.Reason != "mode: fixed:T4" {
		t.Fatalf("tier message %+v", m)
	}
	// Then the browser is told to record.
	if code, body := post("/bench/start", run); code != http.StatusOK || !strings.Contains(body, "1 browser") {
		t.Fatalf("start: %d %s", code, body)
	}
	select {
	case raw := <-b.control:
		var m benchMessage
		if json.Unmarshal(raw, &m) != nil || m != (benchMessage{"bench", "loss3_fixed-high", 90, "fixed:T4"}) {
			t.Fatalf("bench message %s", raw)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no bench message")
	}
	if got := enc.CurrentTier().Name; got != "T4" {
		t.Fatalf("encoder at %s", got)
	}

	// The result arrives from the page.
	if code, _ := get("loss3_fixed-high"); code != http.StatusNotFound {
		t.Fatalf("result before the page sent it: %d", code)
	}
	csv := "t_s,tier,kbps\n1,T4,5900\n"
	resp, err := http.Post(ts.URL+"/bench/result?name=loss3_fixed-high", "text/csv", strings.NewReader(csv))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("saving the result: %v %v", resp.Status, err)
	}
	resp.Body.Close()
	if code, body := get("loss3_fixed-high"); code != http.StatusOK || body != csv {
		t.Fatalf("result: %d %q", code, body)
	}
	if data, _ := os.ReadFile(filepath.Join(dir, "loss3_fixed-high.csv")); string(data) != csv {
		t.Fatalf("file holds %q", data)
	}
	if code, _ := get("../etc/passwd"); code != http.StatusBadRequest {
		t.Fatalf("a path as the name: %d", code)
	}

	// Running it again starts from nothing: the old result is gone.
	if code, body := post("/bench/start", run); code != http.StatusOK {
		t.Fatalf("second start: %d %s", code, body)
	}
	if code, _ := get("loss3_fixed-high"); code != http.StatusNotFound {
		t.Fatalf("the old result is still there: %d", code)
	}
}
