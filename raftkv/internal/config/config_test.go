package config

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != "node1" || cfg.Port != "3001" || cfg.Peers != nil {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if want := filepath.Join("data", "node1"); cfg.DataDir != want {
		t.Fatalf("DataDir = %q, want %q", cfg.DataDir, want)
	}
}

func TestLoadFromEnv(t *testing.T) {
	t.Setenv("NODE_ID", "node2")
	t.Setenv("PEERS", "http://node1:3000, http://node3:3000/,")
	t.Setenv("DATA_DIR", "/data")
	t.Setenv("ELECTION_TIMEOUT_MIN", "1s")
	t.Setenv("ELECTION_TIMEOUT_MAX", "2s")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != "node2" || cfg.DataDir != "/data" {
		t.Fatalf("env not applied: %+v", cfg)
	}
	if want := []string{"http://node1:3000", "http://node3:3000"}; !reflect.DeepEqual(cfg.Peers, want) {
		t.Fatalf("Peers = %q, want %q", cfg.Peers, want)
	}
	if cfg.ElectionTimeoutMin != time.Second || cfg.ElectionTimeoutMax != 2*time.Second {
		t.Fatalf("timeouts not applied: %+v", cfg)
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"peer without scheme": {"PEERS": "node2:3000"},
		"peer not a URL":      {"PEERS": "http://node2:3000,just-a-name"},
		"not a duration":      {"HEARTBEAT_INTERVAL": "fast"},
		"zero":                {"ELECTION_TIMEOUT_MIN": "0s"},
		"min not below max":   {"ELECTION_TIMEOUT_MIN": "300ms", "ELECTION_TIMEOUT_MAX": "300ms"},
		"heartbeat too large": {"HEARTBEAT_INTERVAL": "200ms"},
	} {
		t.Run(name, func(t *testing.T) {
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := Load(); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}
