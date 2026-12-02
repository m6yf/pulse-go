package pulse

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"

	"time"

	bolt "go.etcd.io/bbolt"
)

// spill atomically transfers ownership of the sealed buffers to the disk FIFO.
// Callers hold mu, including across the transaction, so Close can park an
// in-flight attempt with exactly the identity and attempt count it used.
func (w *Writer) spill() error {
	if len(w.ready) == 0 {
		return nil
	}
	var added uint64
	err := w.c.db.Update(func(tx *bolt.Tx) error {
		q, m := tx.Bucket(batches), tx.Bucket(writerMeta)
		for _, b := range w.ready {
			if err := q.Put(num(b.seq), b.body); err != nil {
				return err
			}
			added += uint64(len(b.body))
		}
		if w.disk == 0 {
			if err := w.saveAttempt(m); err != nil {
				return err
			}
		}
		return m.Put([]byte("bytes"), num(w.disk+added))
	})
	if err != nil {
		w.storageErr = err
		w.spillRequired = true
		w.signal()
		return err
	}
	w.disk += added
	w.bytes -= added
	w.ready = nil
	w.spillRequired = false
	return nil
}
func (w *Writer) saveAttempt(m *bolt.Bucket) error {
	if err := m.Put([]byte("attempts"), num(w.attempts)); err != nil {
		return err
	}
	return m.Put([]byte("peer"), []byte(w.previous))
}
func (w *Writer) confirmDisk(b *writeBatch) error {
	n := uint64(len(b.body))
	err := w.c.db.Update(func(tx *bolt.Tx) error {
		q, m := tx.Bucket(batches), tx.Bucket(writerMeta)
		k, v := q.Cursor().First()
		if len(k) != 8 || binary.BigEndian.Uint64(k) != b.seq || uint64(len(v)) != n || w.disk < n {
			return errors.New("pulse: unexpected disk head")
		}
		if err := q.Delete(k); err != nil {
			return err
		}
		for _, key := range []string{"peer", "attempts", "paused", "rejected"} {
			if err := m.Delete([]byte(key)); err != nil {
				return err
			}
		}
		return m.Put([]byte("bytes"), num(w.disk-n))
	})
	if err == nil {
		w.disk -= n
	}
	return err
}
func (w *Writer) pause(reason error) {
	var refused *RejectedError
	err := w.c.db.Update(func(tx *bolt.Tx) error {
		m := tx.Bucket(writerMeta)
		if errors.As(reason, &refused) {
			if err := m.Put([]byte("rejected"), num(uint64(refused.Status))); err != nil {
				return err
			}
			return m.Put([]byte("paused"), []byte(refused.Message))
		}
		return m.Put([]byte("paused"), []byte(reason.Error()))
	})
	w.paused = reason
	if err != nil {
		w.storageErr = err
	}
	w.signal()
}
func (w *Writer) nextBatch() (*writeBatch, error) {
	if w.disk != 0 {
		seq, body, err := w.c.head()
		if err == nil && seq == 0 {
			err = errors.New("pulse: missing durable head")
		}
		return &writeBatch{seq: seq, body: body}, err
	}
	if len(w.ready) == 0 {
		return nil, nil
	}
	return w.ready[0], nil
}

// Prefer a newly elected leader on retry while visiting each known voter before
// reusing one. Across restarts the last attempted address survives with the head.
func (w *Writer) selectPeer(peers []string) string {
	if len(peers) == 0 {
		return ""
	}
	if w.tried == nil {
		w.tried = make(map[string]bool)
		if w.previous != "" {
			w.tried[w.previous] = true
		}
	}
	for _, p := range peers {
		if !w.tried[p] {
			w.tried[p] = true
			return p
		}
	}
	clear(w.tried)
	i := 0
	if len(peers) > 1 && peers[0] == w.previous {
		i = 1
	}
	peer := peers[i]
	w.tried[peer] = true
	return peer
}
func (w *Writer) run() {
	for w.c.ctx.Err() == nil {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return
		}
		if w.storageErr == nil && (w.disk != 0 || w.spillRequired) {
			_ = w.spill()
		}
		if w.storageErr != nil || w.paused != nil || w.disk == 0 && len(w.ready) == 0 {
			w.mu.Unlock()
			select {
			case <-w.c.ctx.Done():
				return
			case <-w.c.wake:
			}
			continue
		}
		b, err := w.nextBatch()
		if err != nil {
			w.storageErr = err
			w.signal()
			w.mu.Unlock()
			continue
		}
		if !w.automaticRecovery && w.attempts >= w.maxAttempts {
			w.pause(ErrRetriesExhausted)
			w.mu.Unlock()
			continue
		}
		peers := w.c.writePeers(b.body)
		peer := w.selectPeer(peers)
		onDisk := w.disk != 0
		if peer != "" {
			w.attempts++
			w.previous = peer
			if onDisk {
				err = w.c.db.Update(func(tx *bolt.Tx) error { return w.saveAttempt(tx.Bucket(writerMeta)) })
				if err != nil {
					w.attempts--
					w.storageErr = err
					w.signal()
					w.mu.Unlock()
					continue
				}
			}
		}
		w.mu.Unlock()
		err = errors.New("pulse: no eligible voters")
		if peer != "" {
			err = w.c.send(w.c.ctx, peer, b.seq, b.body)
		}
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return
		}
		w.c.mu.Lock()
		w.c.lastErr = err
		if err == nil {
			w.c.active = peer
		}
		w.c.mu.Unlock()
		if err == nil {
			if onDisk {
				w.storageErr = w.confirmDisk(b)
			} else {
				w.ready[0] = nil
				w.ready = w.ready[1:]
				w.bytes -= uint64(len(b.body))
			}
			if w.storageErr == nil {
				w.confirmed = b.seq
				w.previous = ""
				w.tried = nil
				w.attempts = 0
			}
			w.signal()
			w.mu.Unlock()
			continue
		}
		w.c.requestRefresh()
		w.sealAll()
		if spillErr := w.spill(); spillErr == nil {
			var rejected *RejectedError
			if errors.As(err, &rejected) {
				w.pause(rejected)
			} else if !w.automaticRecovery && w.attempts >= w.maxAttempts {
				w.pause(fmt.Errorf("%w: %v", ErrRetriesExhausted, err))
			}
		}
		w.signal()
		// Allow a leader election to complete during the default retry window.
		delay := 250 * time.Millisecond << min(w.attempts, 3)
		if w.automaticRecovery && w.attempts >= w.maxAttempts {
			// Cap each subsequent recovery probe at 30s and stagger independent writers.
			ceiling := min(30*time.Second, 4*time.Second<<min(w.attempts-w.maxAttempts, 3))
			delay = ceiling/2 + rand.N(ceiling/2)
		}
		w.mu.Unlock()
		w.waitRetry(delay)
	}
}

// Newly sealed batches can spill during a long outage without bringing the next
// network attempt forward. The timer is independent of application write rate.
func (w *Writer) waitRetry(delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-w.c.ctx.Done():
			return
		case <-timer.C:
			return
		case <-w.c.wake:
			w.mu.Lock()
			if !w.closed && w.storageErr == nil && w.disk != 0 {
				_ = w.spill()
			}
			stop := w.closed || w.storageErr != nil || w.paused != nil
			w.mu.Unlock()
			if stop {
				return
			}
		}
	}
}
