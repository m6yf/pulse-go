package pulse

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

var ErrRetriesExhausted = errors.New("pulse: retry budget exhausted")
var ErrMemoryFull = errors.New("pulse: writer memory budget reached")

// BatchPolicy flushes on the first enabled threshold. MaxEvents=1 sends individual events.
type BatchPolicy struct {
	MaxEvents int
	MaxDelay  time.Duration
}
type WriterConfig struct {
	Config
	Batch                         BatchPolicy
	MaxBatchBytes, MaxMemoryBytes int64
	MaxRetries                    *int // Fast retries before slower recovery. Nil selects three. Zero disables all retries.
	ManualRecovery                bool // Require Resume after exhausting fast retries, including after a restart.
}
type writeBatch struct {
	seq   uint64
	dest  destination
	body  []byte
	count int
	timer *time.Timer
}
type WriterStatus struct {
	MemoryBytes, DiskBytes uint64
	RetriesUsed            uint64
	Paused                 bool
	Recovering             bool // The retained head is retrying automatically after the fast retry budget.
	LastError              error
	ActiveEndpoint         string
}

// Writer accepts individual events into per-table, per-shard memory buffers.
type Writer struct {
	c                             *Client
	cfg                           WriterConfig
	maxAttempts                   uint64
	automaticRecovery             bool
	mu                            sync.Mutex
	open                          map[destination]*writeBatch
	ready                         []*writeBatch
	bytes, disk                   uint64
	high, next, latest, confirmed uint64
	attempts                      uint64
	previous                      string
	tried                         map[string]bool
	paused, storageErr            error
	spillRequired                 bool
	closed                        bool
	changed                       chan struct{}
}

func OpenWriter(cfg WriterConfig) (*Writer, error) {
	if cfg.MaxPendingBytes == 0 {
		cfg.MaxPendingBytes = 64 << 20
	}
	if cfg.MaxMemoryBytes == 0 {
		cfg.MaxMemoryBytes = min(cfg.MaxPendingBytes, 8<<20)
	}
	if cfg.MaxBatchBytes == 0 {
		cfg.MaxBatchBytes = min(cfg.MaxMemoryBytes, 1<<20)
	}
	if cfg.Batch == (BatchPolicy{}) {
		cfg.Batch = BatchPolicy{1000, 250 * time.Millisecond}
	}
	retries := 3
	if cfg.MaxRetries != nil {
		retries = *cfg.MaxRetries
	}
	if retries < 0 || cfg.Batch.MaxEvents < 0 || cfg.Batch.MaxDelay < 0 || cfg.MaxBatchBytes < 1 || cfg.MaxMemoryBytes < cfg.MaxBatchBytes || cfg.MaxPendingBytes < cfg.MaxMemoryBytes {
		return nil, errors.New("pulse: invalid batching, retry or byte limits")
	}
	c, e := openClient(cfg.Config, true)
	if e != nil {
		return nil, e
	}
	w := &Writer{c: c, cfg: cfg, maxAttempts: 1 + uint64(retries), automaticRecovery: retries > 0 && !cfg.ManualRecovery, open: make(map[destination]*writeBatch), changed: make(chan struct{})}
	e = c.db.View(func(tx *bolt.Tx) error {
		m, q := tx.Bucket(writerMeta), tx.Bucket(batches)
		for _, key := range []string{"bytes", "attempts", "rejected"} {
			if v := m.Get([]byte(key)); v != nil && len(v) != 8 {
				return errors.New("pulse: invalid spool counter")
			}
		}
		w.disk = stored(m, "bytes")
		w.attempts = stored(m, "attempts")
		w.previous = string(m.Get([]byte("peer")))
		if msg := m.Get([]byte("paused")); msg != nil {
			if code := stored(m, "rejected"); code != 0 {
				w.paused = &RejectedError{int(code), string(msg)}
			} else if !w.automaticRecovery {
				w.paused = fmt.Errorf("%w: %s", ErrRetriesExhausted, msg)
			}
		}
		k, _ := q.Cursor().Last()
		if (k == nil) != (w.disk == 0) || k != nil && len(k) != 8 {
			return errors.New("pulse: inconsistent writer spool")
		}
		if k != nil {
			w.latest = binary.BigEndian.Uint64(k)
		}
		w.high = q.Sequence()
		w.next = w.high
		return nil
	})
	if e != nil {
		c.Close()
		return nil, e
	}
	// Bound cold start even if every seed is unreachable.
	select {
	case <-c.initial:
	case <-time.After(c.config.AttemptTimeout):
	}
	c.workers.Add(1)
	go func() { defer c.workers.Done(); w.run() }()
	return w, nil
}
func (w *Writer) signal() { close(w.changed); w.changed = make(chan struct{}); w.c.notify() }

// Reserve IDs in blocks. Reopening skips unused IDs so ambiguous healthy writes
// can never collide with a different payload, without syncing each healthy batch.
func (w *Writer) reserve() error {
	if w.high-w.next > uint64(len(w.open))+1 {
		return nil
	}
	if w.high > ^uint64(0)-4096 {
		return errors.New("pulse: producer sequence exhausted")
	}
	high := w.high + 4096
	if e := w.c.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(batches).SetSequence(high) }); e != nil {
		return e
	}
	w.high = high
	return nil
}
func (w *Writer) seal(b *writeBatch) {
	if b.timer != nil {
		b.timer.Stop()
	}
	delete(w.open, b.dest)
	w.next++
	b.seq = w.next
	w.latest = b.seq
	w.ready = append(w.ready, b)
}
func (w *Writer) sealAll() {
	for _, b := range w.open {
		w.seal(b)
	}
}

// WriteEvent copies one timestamped ILP row into RAM. Flush confirms prior admissions.
func (w *Writer) WriteEvent(line []byte) error {
	line = bytes.TrimSuffix(line, []byte{'\n'})
	line = bytes.TrimSuffix(line, []byte{'\r'})
	if bytes.IndexByte(line, '\n') >= 0 {
		return errors.New("pulse: WriteEvent takes one row")
	}
	if e := validateTimestamps(line); e != nil {
		return e
	}
	size := uint64(len(line)) + 1
	if size > uint64(w.cfg.MaxBatchBytes) {
		return errors.New("pulse: event exceeds batch byte limit")
	}
	d, known := routeLine(w.c.currentMap(), line)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.storageErr != nil {
		return w.storageErr
	}
	if w.disk > uint64(w.cfg.MaxPendingBytes)-size || w.bytes > uint64(w.cfg.MaxPendingBytes)-size-w.disk {
		w.sealAll()
		w.c.notify()
		return ErrFull
	}
	if w.bytes > uint64(w.cfg.MaxMemoryBytes)-size {
		w.sealAll()
		w.c.notify()
		return ErrMemoryFull
	}
	if e := w.reserve(); e != nil {
		return e
	}
	b := w.open[d]
	if b != nil && uint64(len(b.body))+size > uint64(w.cfg.MaxBatchBytes) {
		w.seal(b)
		b = nil
	}
	if b == nil {
		b = &writeBatch{dest: d}
		w.open[d] = b
		if w.cfg.Batch.MaxDelay > 0 {
			b.timer = time.AfterFunc(w.cfg.Batch.MaxDelay, func() {
				w.mu.Lock()
				defer w.mu.Unlock()
				if w.open[d] == b && !w.closed {
					w.seal(b)
					w.signal()
				}
			})
		}
	}
	b.body = append(b.body, line...)
	b.body = append(b.body, '\n')
	b.count++
	w.bytes += size
	// Without a routing descriptor only a single event is provably shard-atomic.
	if !known || w.cfg.Batch.MaxEvents > 0 && b.count >= w.cfg.Batch.MaxEvents || int64(len(b.body)) == w.cfg.MaxBatchBytes {
		w.seal(b)
	}
	w.c.notify()
	return nil
}
func (w *Writer) Flush(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	w.sealAll()
	target := w.latest
	w.c.notify()
	for w.confirmed < target {
		if w.closed {
			return ErrClosed
		}
		if w.storageErr != nil {
			return w.storageErr
		}
		if w.paused != nil {
			if e := w.spill(); e != nil {
				return e
			}
			return w.paused
		}
		ch := w.changed
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			w.mu.Lock()
			return ctx.Err()
		case <-ch:
		}
		w.mu.Lock()
	}
	return nil
}
func (w *Writer) Status() WriterStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := WriterStatus{MemoryBytes: w.bytes, DiskBytes: w.disk, Paused: w.paused != nil, LastError: w.paused}
	s.Recovering = w.automaticRecovery && w.disk > 0 && w.attempts >= w.maxAttempts && w.paused == nil && w.storageErr == nil
	if w.attempts > 0 {
		s.RetriesUsed = w.attempts - 1
	}
	if w.storageErr != nil {
		s.LastError = w.storageErr
	}
	w.c.mu.Lock()
	s.ActiveEndpoint = w.c.active
	if s.LastError == nil {
		s.LastError = w.c.lastErr
	}
	w.c.mu.Unlock()
	return s
}

// Resume explicitly grants a fresh attempt budget to the retained head.
func (w *Writer) Resume() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.paused == nil && w.storageErr == nil {
		return nil
	}
	if w.spillRequired {
		if e := w.spill(); e != nil {
			return e
		}
	}
	if w.paused != nil {
		if e := w.c.db.Update(func(tx *bolt.Tx) error {
			m := tx.Bucket(writerMeta)
			if e := m.Delete([]byte("paused")); e != nil {
				return e
			}
			if e := m.Delete([]byte("rejected")); e != nil {
				return e
			}
			return m.Delete([]byte("attempts"))
		}); e != nil {
			return e
		}
		w.attempts = 0
		w.tried = nil
		w.paused = nil
	}
	w.storageErr = nil
	w.signal()
	return nil
}

// Close parks pending RAM batches on disk, including an uncertain in-flight send.
func (w *Writer) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return w.c.Close()
	}
	w.sealAll()
	if e := w.spill(); e != nil {
		w.mu.Unlock()
		return e
	}
	w.closed = true
	w.signal()
	w.mu.Unlock()
	return w.c.Close()
}
func (w *Writer) RefreshTopology(ctx context.Context) error { return w.c.RefreshTopology(ctx) }
