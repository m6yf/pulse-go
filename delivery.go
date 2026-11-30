package pulse

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	bolt "go.etcd.io/bbolt"
)

func (c *Client) head() (seq uint64, body []byte, err error) {
	err = c.db.View(func(tx *bolt.Tx) error {
		k, v := tx.Bucket(batches).Cursor().First()
		if k != nil {
			if len(k) != 8 || len(v) == 0 {
				return errors.New("pulse: invalid batch in spool")
			}
			seq = binary.BigEndian.Uint64(k)
			body = bytes.Clone(v)
		}
		return nil
	})
	return
}
func (c *Client) confirm(seq uint64) error {
	return c.db.Update(func(tx *bolt.Tx) error {
		m, q := tx.Bucket(metadata), tx.Bucket(batches)
		k, v := q.Cursor().First()
		used := stored(m, "bytes")
		n := uint64(len(v))
		if len(k) != 8 || binary.BigEndian.Uint64(k) != seq || stored(m, "confirmed") != seq-1 || n == 0 || n > used {
			return errors.New("pulse: unexpected receipt or spool state")
		}
		if e := q.Delete(k); e != nil {
			return e
		}
		if e := m.Put([]byte("bytes"), num(used-n)); e != nil {
			return e
		}
		return m.Put([]byte("confirmed"), num(seq))
	})
}

// RejectedError reports a definitive refusal. The batch remains in its spool.
type RejectedError struct {
	Status  int
	Message string
}

func (r *RejectedError) Error() string { return fmt.Sprintf("HTTP %d: %s", r.Status, r.Message) }

func (c *Client) send(ctx context.Context, endpoint string, seq uint64, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/write-once", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	sequence := strconv.FormatUint(seq, 10)
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("Pulse-Producer", c.producer)
	req.Header.Set("Pulse-Sequence", sequence)
	if c.config.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.config.Token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		var pos struct {
			Group struct {
				ClusterID []uint8 `json:"cluster_id"`
				Kind      string
				Shard     *uint32
			}
			Log struct {
				Index  uint64
				Term   uint64
				Leader uint64 `json:"leader_node_id"`
			} `json:"log_id"`
		}
		err = json.Unmarshal([]byte(resp.Header.Get("smts-write-position")), &pos)
		c.mu.Lock()
		sameCluster := len(c.clusterID) == 0 || bytes.Equal(c.clusterID, pos.Group.ClusterID)
		c.mu.Unlock()
		if err == nil && sameCluster && len(pos.Group.ClusterID) == 16 && pos.Group.Kind == "data" && pos.Group.Shard != nil && pos.Log.Index > 0 && pos.Log.Term > 0 && pos.Log.Leader > 0 && resp.Header.Get("Pulse-Producer") == c.producer && resp.Header.Get("Pulse-Sequence") == sequence {
			return nil
		}
		return errors.New("pulse: missing or mismatched quorum receipt")
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return err
	}
	var failure struct{ Message, Outcome, Error, Limit string }
	_ = json.Unmarshal(b, &failure)
	switch resp.StatusCode {
	case 400, 413, 422:
		if failure.Outcome == "not_written" {
			return &RejectedError{resp.StatusCode, failure.Message}
		}
	case 401, 403:
		if failure.Error == "license_limit" && failure.Outcome == "not_written" {
			return &RejectedError{resp.StatusCode, "license_limit: " + failure.Limit}
		}
		return &RejectedError{resp.StatusCode, "writer access denied"}
	}
	return fmt.Errorf("pulse: voter returned HTTP %d", resp.StatusCode)
}

func (c *Client) run(ctx context.Context) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		seq, body, err := c.head()
		if err == nil && seq == 0 {
			select {
			case <-ctx.Done():
				return
			case <-c.wake:
			}
			continue
		}
		var winner string
		var rejected *RejectedError
		if err == nil {
			peers := c.writePeers(body)
			err = errors.New("pulse: no discovered or configured voters")
			for _, p := range peers {
				if ctx.Err() != nil {
					return
				}
				err = c.send(ctx, p, seq, body)
				if err == nil {
					winner = p
					err = c.confirm(seq)
					break
				}
				c.requestRefresh()
				if errors.As(err, &rejected) {
					break
				}
			}
		}
		c.mu.Lock()
		c.lastErr = err
		c.refused = 0
		if rejected != nil {
			c.refused = seq
		}
		if winner != "" {
			c.active = winner
		}
		c.broadcast()
		c.mu.Unlock()
		if err == nil {
			backoff = 100 * time.Millisecond
			continue
		}
		// A full failed round backs off even if producers continue to enqueue.
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff/2 + rand.N(backoff/2)):
		}
		backoff = min(2*time.Second, backoff*2)
	}
}
