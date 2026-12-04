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
	if cfg.NodeID != "node1" || cfg.Host != "" || cfg.Port != "3001" || cfg.Peers != nil {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.SnapshotThreshold != 1000 {
		t.Fatalf("SnapshotThreshold = %d, want 1000", cfg.SnapshotThreshold)
	}
	if want := filepath.Join("data", "node1"); cfg.DataDir != want {
		t.Fatalf("DataDir = %q, want %q", cfg.DataDir, want)
	}
}

func TestLoadFromEnv(t *testing.T) {
	t.Setenv("NODE_ID", "node2")
	t.Setenv("HOST", "127.0.0.1")
	t.Setenv("PEERS", "node1=http://node1:3000, node3 = http://node3:3000/,")
	t.Setenv("DATA_DIR", "/data")
	t.Setenv("ELECTION_TIMEOUT_MIN", "1s")
	t.Setenv("ELECTION_TIMEOUT_MAX", "2s")
	t.Setenv("SNAPSHOT_THRESHOLD", "0")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != "node2" || cfg.Host != "127.0.0.1" || cfg.DataDir != "/data" {
		t.Fatalf("env not applied: %+v", cfg)
	}
	want := []Peer{{ID: "node1", URL: "http://node1:3000"}, {ID: "node3", URL: "http://node3:3000"}}
	if !reflect.DeepEqual(cfg.Peers, want) {
		t.Fatalf("Peers = %v, want %v", cfg.Peers, want)
	}
	if cfg.SnapshotThreshold != 0 {
		t.Fatalf("SnapshotThreshold = %d, want 0", cfg.SnapshotThreshold)
	}
	if cfg.ElectionTimeoutMin != time.Second || cfg.ElectionTimeoutMax != 2*time.Second {
		t.Fatalf("timeouts not applied: %+v", cfg)
	}
}

func TestLoadRejectsBadValues(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"peer without a name":    {"PEERS": "http://node2:3000"},
		"peer with empty name":   {"PEERS": "=http://node2:3000"},
		"peer without scheme":    {"PEERS": "node2=node2:3000"},
		"peer not a URL":         {"PEERS": "node2=http://node2:3000,node3=just-a-name"},
		"peer named twice":       {"PEERS": "node2=http://a:3000,node2=http://b:3000"},
		"peer is this node":      {"NODE_ID": "node2", "PEERS": "node2=http://node2:3000"},
		"not a duration":         {"HEARTBEAT_INTERVAL": "fast"},
		"zero":                   {"ELECTION_TIMEOUT_MIN": "0s"},
		"min not below max":      {"ELECTION_TIMEOUT_MIN": "300ms", "ELECTION_TIMEOUT_MAX": "300ms"},
		"heartbeat too large":    {"HEARTBEAT_INTERVAL": "200ms"},
		"threshold not a number": {"SNAPSHOT_THRESHOLD": "lots"},
		"threshold negative":     {"SNAPSHOT_THRESHOLD": "-1"},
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
