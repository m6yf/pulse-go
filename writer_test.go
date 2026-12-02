package pulse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func writerFixture(t *testing.T, handler http.HandlerFunc) WriterConfig {
	t.Helper()
	transport := transportFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		if r.URL.Path == "/cluster/topology" {
			node, _ := strconv.Atoi(r.URL.Hostname()[1:])
			fmt.Fprintf(w, `{"version":1,"cluster_id":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16],"node":%d,"generation":1,"count":1,"nodes":{"1":"n1:80","2":"n2:80","3":"n3:80"},"shards":{"0":{"term":1,"leader":2,"voters":[1,2,3]}},"tables":{"cpu":{"id":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,1],"keys":[]}}}`, node)
		} else if r.URL.Path == "/write-once" {
			handler(w, r)
		} else {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
		}
		return w.Result(), nil
	})
	return WriterConfig{Config: Config{Cluster: "test", Seeds: []string{"http://n1:80"}, SpoolPath: filepath.Join(t.TempDir(), "queue"), Transport: transport}}
}
func TestMemoryPolicies(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy BatchPolicy
		n      int
		want   []int
	}{
		{"individual", BatchPolicy{MaxEvents: 1}, 3, []int{1, 1, 1}},
		{"count", BatchPolicy{MaxEvents: 2}, 3, []int{2, 1}},
		{"time", BatchPolicy{MaxDelay: 100 * time.Millisecond}, 2, []int{2}},
		{"count-or-time", BatchPolicy{MaxEvents: 2, MaxDelay: 100 * time.Millisecond}, 3, []int{2, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observed := make(chan int, 8)
			cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Host != "n2:80" {
					t.Errorf("first hop %s", r.URL.Host)
				}
				b, _ := io.ReadAll(r.Body)
				observed <- strings.Count(string(b), "\n")
				acknowledge(w, r)
			})
			cfg.Batch = tc.policy
			w, e := OpenWriter(cfg)
			if e != nil {
				t.Fatal(e)
			}
			defer w.Close()
			for i := 0; i < tc.n; i++ {
				if e = w.WriteEvent([]byte("cpu v=1i 1")); e != nil {
					t.Fatal(e)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			if tc.name == "count" {
				if e = w.Flush(ctx); e != nil {
					t.Fatal(e)
				}
			}
			for _, n := range tc.want {
				select {
				case got := <-observed:
					if got != n {
						t.Fatalf("batch %d want %d", got, n)
					}
				case <-ctx.Done():
					t.Fatal("missing automatic flush")
				}
			}
			if e = w.Flush(ctx); e != nil {
				t.Fatal(e)
			}
			if st := w.Status(); st.DiskBytes != 0 || st.MemoryBytes != 0 {
				t.Fatal(st)
			}
			if e = w.c.db.View(func(tx *bolt.Tx) error {
				k, _ := tx.Bucket(batches).Cursor().First()
				if k != nil {
					return errors.New("healthy payload on disk")
				}
				return nil
			}); e != nil {
				t.Fatal(e)
			}
		})
	}
}
func TestRetryBudgetAndRestart(t *testing.T) {
	type packet struct{ peer, seq, producer, body string }
	var mu sync.Mutex
	var requests []packet
	var healthy atomic.Bool
	cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		requests = append(requests, packet{r.URL.Host, r.Header.Get("Pulse-Sequence"), r.Header.Get("Pulse-Producer"), string(b)})
		mu.Unlock()
		if !healthy.Load() {
			w.WriteHeader(503)
			return
		}
		acknowledge(w, r)
	})
	cfg.ManualRecovery = true
	cfg.Batch = BatchPolicy{MaxEvents: 1}
	w, e := OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 2; i++ {
		if e = w.WriteEvent([]byte(fmt.Sprintf("cpu v=%di 1", i))); e != nil {
			t.Fatal(e)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	if e = w.Flush(ctx); !errors.Is(e, ErrRetriesExhausted) {
		t.Fatal(e)
	}
	if s := w.Status(); s.DiskBytes == 0 || !s.Paused || s.RetriesUsed != 3 {
		t.Fatal(s)
	}
	mu.Lock()
	if len(requests) != 4 || requests[0].peer != "n2:80" || requests[1].peer == requests[0].peer {
		t.Errorf("unexpected attempts %+v", requests)
	}
	first := requests[0]
	for _, p := range requests {
		if p.seq != first.seq || p.producer != first.producer || p.body != first.body {
			t.Error("retry payload changed")
		}
	}
	mu.Unlock()
	if e = w.Close(); e != nil {
		t.Fatal(e)
	}
	healthy.Store(true)
	w, e = OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	if e = w.Flush(ctx); !errors.Is(e, ErrRetriesExhausted) {
		t.Fatalf("lost pause after reopen: %v", e)
	}
	if e = w.Resume(); e != nil {
		t.Fatal(e)
	}
	if e = w.Flush(ctx); e != nil {
		t.Fatal(e)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 6 || requests[4].seq != first.seq || requests[4].body != first.body || requests[5].seq == first.seq {
		t.Errorf("unexpected resumed FIFO: %+v", requests)
	}
}
func TestDefinitiveBufferedRefusal(t *testing.T) {
	var calls atomic.Int32
	cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(400)
		io.WriteString(w, `{"message":"invalid field","outcome":"not_written"}`)
	})
	w, e := OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	if e = w.WriteEvent([]byte("cpu v=1i 1")); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var rejected *RejectedError
	if !errors.As(w.Flush(ctx), &rejected) {
		t.Fatal("expected rejection")
	}
	if e = w.Close(); e != nil {
		t.Fatal(e)
	}
	w, e = OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	if !errors.As(w.Flush(ctx), &rejected) || calls.Load() != 1 {
		t.Fatal("rejected batch retried")
	}
}

func TestRestartWithOriginalSeedDown(t *testing.T) {
	cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Host != "n2:80" {
			t.Errorf("routing via %s", r.URL.Host)
		}
		acknowledge(w, r)
	})
	w, e := OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	if e = w.WriteEvent([]byte("cpu v=1i 1")); e != nil {
		t.Fatal(e)
	} // partial batch parked by Close
	if e = w.Close(); e != nil {
		t.Fatal(e)
	}
	original := cfg.Transport
	cfg.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "n1:80" {
			return nil, io.ErrUnexpectedEOF
		}
		return original.RoundTrip(r)
	})
	w, e = OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	ctx, done := context.WithTimeout(context.Background(), 4*time.Second)
	defer done()
	if e = w.Flush(ctx); e != nil {
		t.Fatal(e)
	}
	if w.Status().ActiveEndpoint != "http://n2:80" {
		t.Fatal(w.Status())
	}
}
func TestForeignClusterCannotDrainQueue(t *testing.T) {
	var posts atomic.Uint32
	cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) { posts.Add(1); acknowledge(w, r) })
	w, e := OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	if e = w.WriteEvent([]byte("cpu v=1i 1")); e != nil {
		t.Fatal(e)
	}
	if e = w.Close(); e != nil {
		t.Fatal(e)
	}
	original := cfg.Transport
	cfg.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		resp, e := original.RoundTrip(r)
		if e == nil && r.URL.Path == "/cluster/topology" {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			resp.Body = io.NopCloser(strings.NewReader(strings.Replace(string(b), "1,2,3,4", "9,2,3,4", 1)))
		}
		return resp, e
	})
	w, e = OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if e = w.Flush(ctx); !errors.Is(e, context.DeadlineExceeded) || posts.Load() != 0 || w.Status().DiskBytes == 0 {
		t.Fatalf("foreign cluster: %v %+v posts=%d", e, w.Status(), posts.Load())
	}
}
func TestZeroRetriesAndMemoryCap(t *testing.T) {
	var posts atomic.Int32
	cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) { posts.Add(1); w.WriteHeader(503) })
	zero := 0
	cfg.MaxRetries = &zero
	cfg.MaxBatchBytes = 20
	cfg.MaxMemoryBytes = 20
	w, e := OpenWriter(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	if e = w.WriteEvent([]byte("cpu v=1i 1")); e != nil {
		t.Fatal(e)
	}
	if e = w.WriteEvent([]byte("cpu v=2i 2")); !errors.Is(e, ErrMemoryFull) {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if e = w.Flush(ctx); !errors.Is(e, ErrRetriesExhausted) || posts.Load() != 1 {
		t.Fatalf("%v posts=%d", e, posts.Load())
	}
}

func TestBufferedLicenseRefusalNamesLimit(t *testing.T) {
	cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, `{"error":"license_limit","limit":"shards","outcome":"not_written"}`)
	})
	w, err := OpenWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.WriteEvent([]byte("cpu v=1i 1")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var rejected *RejectedError
	if err := w.Flush(ctx); !errors.As(err, &rejected) || rejected.Status != http.StatusForbidden || rejected.Message != "license_limit: shards" {
		t.Fatalf("unexpected license refusal: %v", err)
	}
}

func TestAutomaticRecoveryKeepsDurableIdentity(t *testing.T) {
	var mu sync.Mutex
	var identity string
	var attempts int
	cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		id := r.Header.Get("Pulse-Producer") + "/" + r.Header.Get("Pulse-Sequence") + "/" + string(b)
		mu.Lock()
		defer mu.Unlock()
		if attempts == 0 {
			identity = id
		}
		if id != identity {
			t.Errorf("durable retry changed producer, sequence or payload")
		}
		attempts++
		if attempts <= 2 {
			w.WriteHeader(503)
			return
		}
		acknowledge(w, r)
	})
	retries := 1
	cfg.MaxRetries = &retries
	w, err := OpenWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err = w.WriteEvent([]byte("cpu v=1i 1")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err = w.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if s := w.Status(); s.DiskBytes != 0 || s.Paused || s.Recovering {
		t.Fatal(s)
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 3 {
		t.Fatalf("got %d attempts", attempts)
	}
}

func TestAutomaticRecoveryOfPreviouslyPausedSpool(t *testing.T) {
	var healthy atomic.Bool
	var firstSeq, firstProducer, firstBody string
	var mu sync.Mutex
	cfg := writerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seq, producer := r.Header.Get("Pulse-Sequence"), r.Header.Get("Pulse-Producer")
		mu.Lock()
		if firstSeq == "" {
			firstSeq, firstProducer, firstBody = seq, producer, string(body)
		} else if seq != firstSeq || producer != firstProducer || string(body) != firstBody {
			t.Error("changed head on recovery")
		}
		mu.Unlock()
		if !healthy.Load() {
			w.WriteHeader(503)
			return
		}
		acknowledge(w, r)
	})
	zero := 0
	cfg.MaxRetries = &zero
	w, err := OpenWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.WriteEvent([]byte("cpu v=2i 1")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err = w.Flush(ctx); !errors.Is(err, ErrRetriesExhausted) {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	healthy.Store(true)
	cfg.MaxRetries = nil
	w, err = OpenWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err = w.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if s := w.Status(); s.DiskBytes != 0 || s.Paused {
		t.Fatal(s)
	}
}
