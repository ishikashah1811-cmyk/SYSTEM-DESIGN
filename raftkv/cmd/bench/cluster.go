package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// nodeEnv, set to 1, makes this program run as a node instead.
const nodeEnv = "RAFTKV_BENCH_NODE"

// cluster is three server processes on this machine, listening on
// 127.0.0.1, each with its own data folder in dir.
type cluster struct {
	exe, dir string
	ids      []string
	url      map[string]string // node ID -> base URL
	procs    map[string]*exec.Cmd
	exited   map[string]chan struct{} // closed when a node's process has exited
	hc       *http.Client             // for reads and status checks
}

func newCluster(dir string) (*cluster, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	c := &cluster{
		exe: exe, dir: dir,
		ids:    []string{"node1", "node2", "node3"},
		url:    map[string]string{},
		procs:  map[string]*exec.Cmd{},
		exited: map[string]chan struct{}{},
		hc:     &http.Client{Transport: keepAlive()},
	}
	for _, id := range c.ids {
		addr, err := freeAddr()
		if err != nil {
			return nil, err
		}
		c.url[id] = "http://" + addr
	}
	return c, nil
}

// keepAlive returns an HTTP transport that keeps enough connections open
// for many requests to the same node at once, so that the benchmark does
// not time connection setup.
func keepAlive() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 1024
	t.MaxIdleConnsPerHost = 256
	return t
}

func freeAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	return l.Addr().String(), nil
}

// start starts node id and waits until it answers.
func (c *cluster) start(id string) error {
	host, port, _ := net.SplitHostPort(strings.TrimPrefix(c.url[id], "http://"))
	var peers []string
	for _, other := range c.ids {
		if other != id {
			peers = append(peers, other+"="+c.url[other])
		}
	}
	logPath := filepath.Join(c.dir, id+".log")
	for attempt := 1; ; attempt++ {
		logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		cmd := exec.Command(c.exe)
		// Later entries win, so these replace any the user has set.
		cmd.Env = append(os.Environ(),
			nodeEnv+"=1", "NODE_ID="+id, "HOST="+host, "PORT="+port,
			"PEERS="+strings.Join(peers, ","), "DATA_DIR="+filepath.Join(c.dir, id))
		cmd.Stdout, cmd.Stderr = logFile, logFile
		if err := cmd.Start(); err != nil {
			logFile.Close()
			return fmt.Errorf("starting %s: %w", id, err)
		}
		exited := make(chan struct{})
		go func() {
			cmd.Wait()
			logFile.Close()
			close(exited)
		}()
		c.procs[id], c.exited[id] = cmd, exited
		if c.waitUp(id, exited) {
			return nil
		}
		c.kill(id)
		last := lastLine(logPath)
		// A port can stay taken for a moment after a process is killed.
		if strings.Contains(last, "address already in use") || strings.Contains(last, "Only one usage") {
			if attempt < 50 {
				time.Sleep(100 * time.Millisecond)
				continue
			}
		}
		return fmt.Errorf("%s did not start; the last line of its log, %s: %s", id, logPath, last)
	}
}

// waitUp waits up to 10 seconds for node id to answer, and reports whether
// it did. It gives up as soon as the process exits.
func (c *cluster) waitUp(id string, exited <-chan struct{}) bool {
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if _, err := c.status(id); err == nil {
			return true
		}
		select {
		case <-exited:
			return false
		default:
		}
	}
	return false
}

// kill kills node id at once, as a crash or power cut would, and waits
// until its process has exited.
func (c *cluster) kill(id string) {
	cmd, ok := c.procs[id]
	if !ok {
		return
	}
	cmd.Process.Kill()
	<-c.exited[id]
	delete(c.procs, id)
	delete(c.exited, id)
}

func (c *cluster) stopAll() {
	for _, id := range c.ids {
		c.kill(id)
	}
}

// running returns the IDs of the nodes that are running.
func (c *cluster) running() []string {
	var ids []string
	for _, id := range c.ids {
		if _, ok := c.procs[id]; ok {
			ids = append(ids, id)
		}
	}
	return ids
}

// order returns every node's URL, first's first: a client tries them in
// this order.
func (c *cluster) order(first string) []string {
	urls := []string{c.url[first]}
	for _, id := range c.ids {
		if id != first {
			urls = append(urls, c.url[id])
		}
	}
	return urls
}

type status struct {
	Role        string `json:"role"`
	Term        int    `json:"term"`
	Leader      string `json:"leader"`
	LastIndex   int    `json:"lastIndex"`
	CommitIndex int    `json:"commitIndex"`
}

func (c *cluster) status(id string) (status, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	var s status
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url[id]+"/raft/status", nil)
	if err != nil {
		return s, err
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return s, fmt.Errorf("%s: GET /raft/status: %s", id, resp.Status)
	}
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

// waitSettled waits until every node runs, agrees on the leader and term,
// and has committed the same entries, and returns the leader and term.
func (c *cluster) waitSettled() (string, int, error) {
	var last string
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var all []status
		for _, id := range c.running() {
			if s, err := c.status(id); err == nil {
				all = append(all, s)
			}
		}
		if len(all) < len(c.ids) {
			last = fmt.Sprintf("%d of %d nodes answer", len(all), len(c.ids))
			continue
		}
		settled := all[0].Leader != ""
		leaders := 0
		for _, s := range all {
			settled = settled && s.Leader == all[0].Leader && s.Term == all[0].Term && s.CommitIndex == all[0].CommitIndex
			if s.Role == "leader" {
				leaders++
			}
		}
		if settled && leaders == 1 {
			return all[0].Leader, all[0].Term, nil
		}
		last = fmt.Sprintf("%+v", all)
	}
	return "", 0, errors.New("the cluster did not settle in 20s: " + last)
}

// get reads key from node, and fails unless the answer is 200 OK.
func (c *cluster) get(node, key, query string) error {
	resp, err := c.hc.Get(c.url[node] + "/kv/" + key + query)
	if err != nil {
		return err
	}
	body := readAll(resp)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s %s", key, resp.Status, strings.TrimSpace(body))
	}
	return nil
}

func lastLine(path string) string {
	b, _ := os.ReadFile(path)
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	return lines[len(lines)-1]
}
