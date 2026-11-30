package pulse

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

type routingTable struct {
	ID   []byte
	Keys [][2]*string
}
type shardInfo struct {
	Voters []uint64
	Term   uint64
	Leader uint64
}
type topology struct {
	Version          int
	ClusterID        []byte `json:"cluster_id"`
	Node, Generation uint64
	Count            int
	Nodes            map[uint64]string
	Shards           map[int]shardInfo
	Tables           map[string]routingTable
	ordered          []string
}

var errForeignCluster = errors.New("pulse: foreign cluster topology")

func (c *Client) requestRefresh() {
	select {
	case c.refresh <- struct{}{}:
	default:
	}
}
func (c *Client) tend(ctx context.Context) {
	first := true
	for ctx.Err() == nil {
		_ = c.RefreshTopology(ctx)
		if first {
			close(c.initial)
			first = false
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(c.config.TopologyInterval):
		case <-c.refresh:
			select {
			case <-ctx.Done():
				return
			case <-time.After(min(100*time.Millisecond, c.config.TopologyInterval)):
			}
		}
	}
}

// RefreshTopology polls seeds and known members. Normal clients do this in the background.
func (c *Client) RefreshTopology(ctx context.Context) error {
	select {
	case c.tendGate <- struct{}{}:
		defer func() { <-c.tendGate }()
	case <-c.ctx.Done():
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	peers := c.peerCandidates(true)
	type observation struct {
		p   string
		m   *topology
		err error
	}
	results := make(chan observation, len(peers))
	jobs := make(chan string, len(peers))
	for _, p := range peers {
		jobs <- p
	}
	close(jobs)
	for i := 0; i < min(4, len(peers)); i++ {
		go func() {
			for p := range jobs {
				m, e := c.fetchMap(ctx, p)
				results <- observation{p, m, e}
			}
		}()
	}
	var last error = errors.New("pulse: no reachable topology seed")
	success := false
	for range peers {
		res := <-results
		if res.err == nil {
			res.err = c.installMap(res.m)
		}
		c.mu.Lock()
		if res.err != nil {
			last = res.err
			if errors.Is(res.err, errForeignCluster) {
				c.foreign[res.p] = true
				delete(c.verified, res.p)
			}
			if c.topo != nil {
				c.unhealthy[res.p] = true
			}
		} else {
			delete(c.unhealthy, res.p)
			delete(c.foreign, res.p)
			c.verified[res.p] = true
			success = true
		}
		c.mu.Unlock()
	}
	if success {
		return nil
	}
	return last
}
func (c *Client) fetchMap(ctx context.Context, peer string) (*topology, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", peer+"/cluster/topology", nil)
	if err != nil {
		return nil, err
	}
	if c.config.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.config.Token)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("pulse: topology HTTP %d", res.StatusCode)
	}
	const maxBytes = 20 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxBytes {
		return nil, errors.New("pulse: topology too large")
	}
	var m topology
	if err = json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	if m.Version != 1 || len(m.ClusterID) != 16 || m.Count < 1 || m.Count > 256 || m.Nodes[m.Node] == "" {
		return nil, errors.New("pulse: invalid cluster map")
	}
	u, _ := url.Parse(peer)
	for id, addr := range m.Nodes {
		host, p, e := net.SplitHostPort(addr)
		port, pe := strconv.Atoi(p)
		if e != nil || pe != nil || port < 1 || port > 65535 || id == 0 || host == "" || strings.ContainsAny(host, "/?#@%\\") {
			return nil, errors.New("pulse: invalid advertised endpoint")
		}
		m.Nodes[id] = u.Scheme + "://" + net.JoinHostPort(host, p)
		m.ordered = append(m.ordered, m.Nodes[id])
	}
	sort.Strings(m.ordered)
	for shard, s := range m.Shards {
		if shard < 0 || shard >= m.Count || len(s.Voters) != 3 || s.Leader != 0 && !slices.Contains(s.Voters, s.Leader) {
			return nil, errors.New("pulse: invalid shard map")
		}
		for _, id := range s.Voters {
			if m.Nodes[id] == "" {
				return nil, errors.New("pulse: missing voter address")
			}
		}
	}
	for _, t := range m.Tables {
		if len(t.ID) != 16 {
			return nil, errors.New("pulse: invalid table identity")
		}
		for _, k := range t.Keys {
			if k[0] == nil || (*k[0] != "timestamp" && k[1] == nil) {
				return nil, errors.New("pulse: invalid routing key")
			}
		}
	}
	return &m, nil
}
func (c *Client) installMap(m *topology) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.clusterID) != 0 && !bytes.Equal(c.clusterID, m.ClusterID) {
		return errForeignCluster
	}
	if c.topo != nil {
		old := c.topo
		if m.Count != old.Count {
			return errForeignCluster
		}
		if m.Generation < old.Generation {
			return nil
		}
		for i, s := range m.Shards {
			prev := old.Shards[i]
			if slices.Equal(prev.Voters, s.Voters) && (prev.Term > s.Term || prev.Term == s.Term && s.Leader == 0) {
				s.Leader = prev.Leader
				s.Term = prev.Term
				m.Shards[i] = s
			}
		}
	}
	if len(c.clusterID) == 0 || !slices.Equal(c.cachedPeers, m.ordered) {
		members, err := json.Marshal(m.ordered)
		if err != nil {
			return err
		}
		if err = c.db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket(c.meta)
			if err := b.Put([]byte("cluster-id"), m.ClusterID); err != nil {
				return err
			}
			return b.Put([]byte("members"), members)
		}); err != nil {
			return err
		}
		c.cachedPeers = m.ordered
	}
	c.clusterID = m.ClusterID
	c.topo = m
	return nil
}
func (c *Client) currentMap() *topology { c.mu.Lock(); defer c.mu.Unlock(); return c.topo }

type destination struct {
	tableID string
	shard   int
}

func (c *Client) writePeers(body []byte) []string {
	line, _, _ := bytes.Cut(body, []byte{'\n'})
	m := c.currentMap()
	dest, ok := routeLine(m, line)
	return c.destinationPeers(dest, ok)
}
func (c *Client) destinationPeers(d destination, known bool) []string {
	peers := c.peers()
	if !known {
		return peers
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.topo == nil {
		return peers
	}
	s := c.topo.Shards[d.shard]
	leader := c.topo.Nodes[s.Leader]
	if leader != "" && !c.unhealthy[leader] && slices.Contains(peers, leader) {
		return append([]string{leader}, slices.DeleteFunc(peers, func(p string) bool { return p == leader })...)
	}
	return peers
}
func (t routingTable) identity() string { return hex.EncodeToString(t.ID) }
