package pulse

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Query returns the complete JSON response from the read-only SQL endpoint,
// including read positions and any server-side truncation metadata. A retry
// starts a fresh read and can observe later commits. No partial response is
// exposed. Without a caller deadline the whole operation is limited to 30s.
func (c *Client) Query(ctx context.Context, sql string) (json.RawMessage, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}
	body, err := json.Marshal(struct {
		SQL string `json:"sql"`
	}{sql})
	if err != nil {
		return nil, err
	}
	var last error
	for ctx.Err() == nil {
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return nil, ErrClosed
		}
		for _, peer := range c.peers() {
			if ctx.Err() != nil {
				break
			}
			data, retry, err := c.read(ctx, peer, body)
			if err == nil || !retry {
				return data, err
			}
			last = err
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
	if last != nil {
		return nil, fmt.Errorf("pulse: read failed (%v): %w", last, ctx.Err())
	}
	return nil, ctx.Err()
}

func (c *Client) read(ctx context.Context, peer string, body []byte) (json.RawMessage, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, peer+"/query", bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.config.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.config.Token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil {
			return nil, true, err
		}
		retry := false
		switch resp.StatusCode {
		case 409, 429, 502, 503, 504:
			retry = true
		}
		return nil, retry, fmt.Errorf("pulse: query HTTP %d: %s", resp.StatusCode, b)
	}
	const limit = 16 << 20
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, true, err
	}
	if len(b) > limit {
		return nil, false, fmt.Errorf("pulse: query response exceeds %d bytes", limit)
	}
	if !json.Valid(b) {
		return nil, true, fmt.Errorf("pulse: incomplete query response")
	}
	return b, false, nil
}
