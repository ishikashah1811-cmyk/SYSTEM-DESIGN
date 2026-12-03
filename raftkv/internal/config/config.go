// Package config reads a node's settings from environment variables.
package config

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Config struct {
	NodeID  string
	Port    string
	Peers   []string // base URLs of the other nodes, e.g. http://node2:3000
	DataDir string   // where this node keeps its write-ahead log

	// Raft timing. Each election timeout is picked at random in
	// [ElectionTimeoutMin, ElectionTimeoutMax).
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
}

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
		Port:   env("PORT", "3001"),
	}
	cfg.DataDir = env("DATA_DIR", filepath.Join("data", cfg.NodeID))
	if p := os.Getenv("PEERS"); p != "" {
		for _, peer := range strings.Split(p, ",") {
			peer = strings.TrimSpace(peer)
			if peer == "" {
				continue
			}
			u, err := url.Parse(peer)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return Config{}, fmt.Errorf("config: PEERS entry %q is not a URL such as http://node2:3000", peer)
			}
			cfg.Peers = append(cfg.Peers, strings.TrimSuffix(peer, "/"))
		}
	}

	var err error
	if cfg.HeartbeatInterval, err = envDuration("HEARTBEAT_INTERVAL", 50*time.Millisecond); err != nil {
		return Config{}, err
	}
	if cfg.ElectionTimeoutMin, err = envDuration("ELECTION_TIMEOUT_MIN", 150*time.Millisecond); err != nil {
		return Config{}, err
	}
	if cfg.ElectionTimeoutMax, err = envDuration("ELECTION_TIMEOUT_MAX", 300*time.Millisecond); err != nil {
		return Config{}, err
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
