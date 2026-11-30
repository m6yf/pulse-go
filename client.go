// Package pulse provides durable, cluster-aware writes to Pulse sharded append tables.
package pulse

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	ErrFull    = errors.New("pulse: spool byte limit reached")
	ErrClosed  = errors.New("pulse: client closed")
	metadata   = []byte("pulse-go-v1")
	batches    = []byte("pending")
	writerMeta = []byte("pulse-go-buffered-v1")
)

type Config struct {
	// Cluster is a stable operator-assigned name for this logical cluster.
	Cluster string
	// Seeds contains base HTTP(S) URLs of voters belonging to Cluster.
	Seeds []string
	// DiscoveryDomain optionally discovers HTTPS endpoints at _pulse._tcp.DOMAIN.
	DiscoveryDomain  string
	Token            string
	SpoolPath        string
	MaxPendingBytes  int64             // Defaults to 64 MiB of ILP payload.
	AttemptTimeout   time.Duration     // Defaults to two seconds per voter.
	TopologyInterval time.Duration     // Background cluster polling interval (default one second).
	DisableTopology  bool              // Use only explicitly configured and DNS-discovered endpoints.
	Transport        http.RoundTripper // Optional transport, for example to configure mTLS.
}

// Ticket identifies one locally accepted batch, including across process restarts.
type Ticket struct {
	Producer string
	Sequence uint64
}

type Status struct {
	PendingBytes   uint64
	Confirmed      uint64
	ActiveEndpoint string // Last endpoint that acknowledged a batch.
	LastError      error
}

type Client struct {
	ctx         context.Context
	meta        []byte
	topo        *topology
	clusterID   []byte
	verified    map[string]bool
	foreign     map[string]bool
	initial     chan struct{}
	unhealthy   map[string]bool
	refresh     chan struct{}
	tendGate    chan struct{}
	config      Config
	db          *bolt.DB
	producer    string
	http        *http.Client
	cancel      context.CancelFunc
	workers     sync.WaitGroup
	closeOnce   sync.Once
	closeErr    error
	wake        chan struct{}
	mu          sync.Mutex
	changed     chan struct{}
	closed      bool
	active      string
	lastErr     error
	refused     uint64
	discovered  []string
	cachedPeers []string
}

func num(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }
func stored(b *bolt.Bucket, key string) uint64 {
	v := b.Get([]byte(key))
	if v == nil {
		return 0
	}
	return binary.BigEndian.Uint64(v)
}

// Open acquires exclusive access to the spool and resumes pending delivery.
// It can start while the cluster is unreachable.
func Open(cfg Config) (*Client, error) {
	return openClient(cfg, false)
}
func openClient(cfg Config, buffered bool) (*Client, error) {
	if cfg.TopologyInterval == 0 {
		cfg.TopologyInterval = time.Second
	}
	if cfg.TopologyInterval < 0 {
		return nil, errors.New("pulse: invalid topology interval")
	}
	if cfg.Cluster == "" || cfg.SpoolPath == "" {
		return nil, errors.New("pulse: cluster and spool path are required")
	}
	if cfg.MaxPendingBytes == 0 {
		cfg.MaxPendingBytes = 64 << 20
	}
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = 2 * time.Second
	}
	if cfg.AttemptTimeout < 0 || cfg.MaxPendingBytes < 1 {
		return nil, errors.New("pulse: invalid timeout or spool budget")
	}
	if err := validateEndpoints(&cfg); err != nil {
		return nil, err
	}
	db, err := bolt.Open(cfg.SpoolPath, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	c := &Client{config: cfg, db: db, wake: make(chan struct{}, 1), changed: make(chan struct{}), http: &http.Client{
		Timeout: cfg.AttemptTimeout, Transport: cfg.Transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	c.meta = metadata
	if buffered {
		c.meta = writerMeta
	}
	c.refresh = make(chan struct{}, 1)
	c.tendGate = make(chan struct{}, 1)
	c.unhealthy = make(map[string]bool)
	c.verified = make(map[string]bool)
	c.foreign = make(map[string]bool)
	c.initial = make(chan struct{})
	err = db.Update(func(tx *bolt.Tx) error {
		m, q := tx.Bucket(c.meta), tx.Bucket(batches)
		if m == nil && q == nil {
			if k, _ := tx.Cursor().First(); k != nil {
				return errors.New("pulse: unrecognized spool")
			}
			var e error
			if m, e = tx.CreateBucket(c.meta); e != nil {
				return e
			}
			if q, e = tx.CreateBucket(batches); e != nil {
				return e
			}
			var id [16]byte
			if _, e = rand.Read(id[:]); e != nil {
				return e
			}
			if e = m.Put([]byte("producer"), id[:]); e != nil {
				return e
			}
			if e = m.Put([]byte("cluster"), []byte(cfg.Cluster)); e != nil {
				return e
			}
		}
		if m == nil || q == nil || len(m.Get([]byte("producer"))) != 16 || string(m.Get([]byte("cluster"))) != cfg.Cluster {
			return errors.New("pulse: invalid spool or different cluster")
		}
		for _, key := range []string{"bytes", "confirmed"} {
			v := m.Get([]byte(key))
			if v != nil && len(v) != 8 {
				return errors.New("pulse: invalid spool metadata")
			}
		}
		k, _ := q.Cursor().First()
		ack := stored(m, "confirmed")
		if !buffered && (ack > q.Sequence() || (k == nil) != (ack == q.Sequence()) || (k == nil) != (stored(m, "bytes") == 0) || (k != nil && (len(k) != 8 || binary.BigEndian.Uint64(k) != ack+1))) {
			return errors.New("pulse: inconsistent pending sequence")
		}
		c.clusterID = bytes.Clone(m.Get([]byte("cluster-id")))
		if raw := m.Get([]byte("members")); raw != nil {
			if err := json.Unmarshal(raw, &c.cachedPeers); err != nil {
				return err
			}
			check := Config{Seeds: c.cachedPeers}
			if err := validateEndpoints(&check); err != nil {
				return err
			}
		}
		c.producer = hex.EncodeToString(m.Get([]byte("producer")))
		return nil
	})
	if err == nil {
		var dir *os.File
		dir, err = os.Open(filepath.Dir(cfg.SpoolPath))
		if err == nil {
			err = dir.Sync()
			dir.Close()
		}
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.ctx = ctx
	c.cancel = cancel
	if !cfg.DisableTopology {
		c.workers.Add(1)
		go func() { defer c.workers.Done(); c.tend(ctx) }()
	} else {
		close(c.initial)
	}
	if !buffered {
		c.workers.Add(1)
		go func() { defer c.workers.Done(); c.run(ctx) }()
	}
	if cfg.DiscoveryDomain != "" {
		c.workers.Add(1)
		go func() { defer c.workers.Done(); c.discover(ctx) }()
	}
	return c, nil
}

func (c *Client) notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}
func (c *Client) broadcast() { close(c.changed); c.changed = make(chan struct{}) }

// validateTimestamps catches a missing capture time before a batch becomes
// the head of a durable queue. Pulse validates all remaining ILP semantics.
func validateTimestamps(payload []byte) error {
	if len(payload) == 0 {
		return errors.New("pulse: empty batch")
	}
	for len(payload) > 0 {
		line, rest, _ := bytes.Cut(payload, []byte{'\n'})
		payload = rest
		line = bytes.TrimSuffix(line, []byte{'\r'})
		last := bytes.LastIndexByte(line, ' ')
		if last < 1 || bytes.IndexByte(line[:last], ' ') < 1 {
			return errors.New("pulse: each ILP row needs fields and an explicit timestamp")
		}
		if _, err := strconv.ParseInt(string(line[last+1:]), 10, 64); err != nil {
			return errors.New("pulse: invalid nanosecond timestamp")
		}
	}
	return nil
}

// Enqueue syncs one atomic, single-shard ILP batch to local disk. Each row must
// have an explicit timestamp. Use Wait on the returned ticket for quorum confirmation.
func (c *Client) Enqueue(payload []byte) (Ticket, error) {
	if int64(len(payload)) > c.config.MaxPendingBytes {
		return Ticket{}, ErrFull
	}
	if err := validateTimestamps(payload); err != nil {
		return Ticket{}, err
	}
	var ticket Ticket
	err := c.db.Update(func(tx *bolt.Tx) error {
		m, q := tx.Bucket(metadata), tx.Bucket(batches)
		used := stored(m, "bytes")
		size := uint64(len(payload))
		limit := uint64(c.config.MaxPendingBytes)
		if used > limit-size {
			return ErrFull
		}
		if q.Sequence() == ^uint64(0) {
			return errors.New("pulse: sequence exhausted")
		}
		seq, err := q.NextSequence()
		if err != nil {
			return err
		}
		if err = q.Put(num(seq), payload); err != nil {
			return err
		}
		ticket = Ticket{c.producer, seq}
		return m.Put([]byte("bytes"), num(used+size))
	})
	if errors.Is(err, bolt.ErrDatabaseNotOpen) {
		return Ticket{}, ErrClosed
	}
	if err != nil {
		return Ticket{}, err
	}
	c.notify()
	return ticket, nil
}

// Wait can be retried with the same ticket. A timeout leaves the batch pending.
func (c *Client) Wait(ctx context.Context, t Ticket) error {
	if t.Producer != c.producer || t.Sequence == 0 {
		return errors.New("pulse: invalid ticket")
	}
	for {
		c.mu.Lock()
		ch, closed, blocked, last := c.changed, c.closed, c.refused, c.lastErr
		c.mu.Unlock()
		if closed {
			return ErrClosed
		}
		var confirmed, latest uint64
		err := c.db.View(func(tx *bolt.Tx) error {
			confirmed = stored(tx.Bucket(metadata), "confirmed")
			latest = tx.Bucket(batches).Sequence()
			return nil
		})
		if errors.Is(err, bolt.ErrDatabaseNotOpen) {
			return ErrClosed
		}
		if err != nil {
			return err
		}
		if t.Sequence > latest {
			return errors.New("pulse: unknown ticket")
		}
		if t.Sequence <= confirmed {
			return nil
		}
		if blocked > confirmed && blocked <= t.Sequence {
			return fmt.Errorf("pulse: queue blocked at sequence %d: %w", blocked, last)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (c *Client) Status() (Status, error) {
	c.mu.Lock()
	s := Status{ActiveEndpoint: c.active, LastError: c.lastErr}
	c.mu.Unlock()
	err := c.db.View(func(tx *bolt.Tx) error {
		m := tx.Bucket(metadata)
		s.Confirmed = stored(m, "confirmed")
		s.PendingBytes = stored(m, "bytes")
		return nil
	})
	if errors.Is(err, bolt.ErrDatabaseNotOpen) {
		return s, ErrClosed
	}
	return s, err
}

// Close stops delivery and preserves pending batches for the next Open.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.broadcast()
		c.mu.Unlock()
		c.cancel()
		c.workers.Wait()
		c.closeErr = c.db.Close()
	})
	return c.closeErr
}
