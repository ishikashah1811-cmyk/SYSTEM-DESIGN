// Package config reads a node's settings from environment variables.
package config

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	NodeID  string
	Host    string // the address to listen on: empty means every interface
	Port    string
	Peers   []Peer // the other nodes
	DataDir string // where this node keeps its write-ahead log

	// Raft timing. Each election timeout is picked at random in
	// [ElectionTimeoutMin, ElectionTimeoutMax).
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration

	// SnapshotThreshold is how many log entries a node applies after its
	// last snapshot before it takes a new one and trims its log. 0 means
	// never.
	SnapshotThreshold int
}

// Peer is another node in the cluster: its NODE_ID and the base URL it
// can be reached at.
type Peer struct {
	ID  string
	URL string // e.g. http://node2:3000
}

func (p Peer) String() string { return p.ID + "=" + p.URL }

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("config: %s=%q is not a positive duration such as 150ms", key, v)
	}
	return d, nil
}

// Load reads the config from the environment. Anything unset falls back to
// a default suitable for running a single node locally.
func Load() (Config, error) {
	cfg := Config{
		NodeID: env("NODE_ID", "node1"),
		Host:   os.Getenv("HOST"),
		Port:   env("PORT", "3001"),
	}
	cfg.DataDir = env("DATA_DIR", filepath.Join("data", cfg.NodeID))
	peers, err := parsePeers(os.Getenv("PEERS"), cfg.NodeID)
	if err != nil {
		return Config{}, err
	}
	cfg.Peers = peers

	if cfg.HeartbeatInterval, err = envDuration("HEARTBEAT_INTERVAL", 50*time.Millisecond); err != nil {
		return Config{}, err
	}
	if cfg.ElectionTimeoutMin, err = envDuration("ELECTION_TIMEOUT_MIN", 150*time.Millisecond); err != nil {
		return Config{}, err
	}
	if cfg.ElectionTimeoutMax, err = envDuration("ELECTION_TIMEOUT_MAX", 300*time.Millisecond); err != nil {
		return Config{}, err
	}
	threshold := env("SNAPSHOT_THRESHOLD", "1000")
	if cfg.SnapshotThreshold, err = strconv.Atoi(threshold); err != nil || cfg.SnapshotThreshold < 0 {
		return Config{}, fmt.Errorf("config: SNAPSHOT_THRESHOLD=%q is not a whole number of entries, such as 1000 (0 turns snapshots off)", threshold)
	}
	if cfg.ElectionTimeoutMin >= cfg.ElectionTimeoutMax {
		return Config{}, fmt.Errorf("config: ELECTION_TIMEOUT_MIN (%s) must be less than ELECTION_TIMEOUT_MAX (%s)",
			cfg.ElectionTimeoutMin, cfg.ElectionTimeoutMax)
	}
	if cfg.HeartbeatInterval >= cfg.ElectionTimeoutMin {
		return Config{}, fmt.Errorf("config: HEARTBEAT_INTERVAL (%s) must be less than ELECTION_TIMEOUT_MIN (%s)",
			cfg.HeartbeatInterval, cfg.ElectionTimeoutMin)
	}
	return cfg, nil
}

// parsePeers reads PEERS, a comma-separated list of the other nodes written
// as NODE_ID=URL, e.g. node2=http://node2:3000,node3=http://node3:3000.
func parsePeers(list, self string) ([]Peer, error) {
	var peers []Peer
	seen := map[string]bool{self: true}
	for _, entry := range strings.Split(list, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		id, rawURL, ok := strings.Cut(entry, "=")
		id = strings.TrimSpace(id)
		u, err := url.Parse(strings.TrimSpace(rawURL))
		if !ok || id == "" || err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("config: PEERS entry %q should look like node2=http://node2:3000", entry)
		}
		if seen[id] {
			return nil, fmt.Errorf("config: PEERS names %s twice, or names this node itself", id)
		}
		seen[id] = true
		peers = append(peers, Peer{ID: id, URL: strings.TrimSuffix(u.String(), "/")})
	}
	return peers, nil
}
