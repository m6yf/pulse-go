package pulse

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func acknowledge(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Pulse-Producer", r.Header.Get("Pulse-Producer"))
	w.Header().Set("Pulse-Sequence", r.Header.Get("Pulse-Sequence"))
	w.Header().Set("smts-write-position", `{"group":{"kind":"data","shard":0,"cluster_id":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16]},"log_id":{"index":1,"term":1,"leader_node_id":1}}`)
	w.WriteHeader(204)
}
func TestLostReplyAndReopen(t *testing.T) {
	type packet struct{ producer, seq, body string }
	read := func(r *http.Request) packet {
		b, _ := io.ReadAll(r.Body)
		return packet{r.Header.Get("Pulse-Producer"), r.Header.Get("Pulse-Sequence"), string(b)}
	}
	ch := make(chan packet, 1)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := read(r)
		select {
		case ch <- p:
		default:
		}
		w.WriteHeader(204) // Simulate a commit followed by an unusable receipt.
	}))
	defer first.Close()
	cfg := Config{DisableTopology: true, Seeds: []string{first.URL}, SpoolPath: filepath.Join(t.TempDir(), "outbox"), Cluster: "test", MaxPendingBytes: 14}
	c, e := Open(cfg)
	if e != nil {
		t.Fatal(e)
	}
	payload := []byte("cpu v=1i 1\n")
	tk, e := c.Enqueue(payload)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = c.Enqueue(payload); !errors.Is(e, ErrFull) {
		t.Fatalf("limit: %v", e)
	}
	var p packet
	select {
	case p = <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("first send missing")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if e = c.Wait(ctx, tk); !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("unconfirmed batch: %v", e)
	}
	if e = c.Close(); e != nil {
		t.Fatal(e)
	}
	other := cfg
	other.Cluster = "different"
	if c2, err := Open(other); err == nil {
		c2.Close()
		t.Fatal("opened spool for another logical cluster")
	}
	replay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := read(r); got != p {
			t.Errorf("replay differs: %v != %v", got, p)
		}
		acknowledge(w, r)
	}))
	defer replay.Close()
	cfg.Seeds = []string{replay.URL}
	c, e = Open(cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	ctx2, done := context.WithTimeout(context.Background(), 3*time.Second)
	defer done()
	if e = c.Wait(ctx2, tk); e != nil {
		t.Fatal(e)
	}
	s, e := c.Status()
	if e != nil || s.PendingBytes != 0 || s.Confirmed != tk.Sequence {
		t.Fatal(s, e)
	}
}
func TestConcurrentAdmission(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(acknowledge))
	defer peer.Close()
	c, err := Open(Config{Cluster: "test", Seeds: []string{peer.URL}, SpoolPath: filepath.Join(t.TempDir(), "queue")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var group sync.WaitGroup
	var mu sync.Mutex
	tickets := map[uint64]Ticket{}
	for i := 0; i < 32; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			ticket, e := c.Enqueue([]byte("cpu v=1i 123"))
			if e != nil {
				t.Error(e)
				return
			}
			mu.Lock()
			tickets[ticket.Sequence] = ticket
			mu.Unlock()
		}()
	}
	group.Wait()
	if len(tickets) != 32 {
		t.Fatalf("lost admission: %d", len(tickets))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if e := c.Wait(ctx, tickets[32]); e != nil {
		t.Fatal(e)
	}
}
func TestDiscoveryTargets(t *testing.T) {
	records := []*net.SRV{{Target: "A.pool.local.", Port: 443}, {Target: "evilpool.local.", Port: 443}, {Target: "A.pool.local.", Port: 443}, {Target: ".", Port: 443}, {Target: "b.pool.local.", Port: 8443}}
	if got := srvEndpoints("pool.local", records); !reflect.DeepEqual(got, []string{"https://a.pool.local:443", "https://b.pool.local:8443"}) {
		t.Fatal(got)
	}
}
func TestDefinitiveRefusalStaysQueued(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		io.WriteString(w, `{"message":"cross_shard_batch","outcome":"not_written"}`)
	}))
	defer peer.Close()
	c, e := Open(Config{Cluster: "test", Seeds: []string{peer.URL}, SpoolPath: filepath.Join(t.TempDir(), "queue")})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	tk, e := c.Enqueue([]byte("cpu v=1i 1\ncpu v=2i 2"))
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Wait(ctx, tk); err == nil || !strings.Contains(err.Error(), "cross_shard_batch") {
		t.Fatal(err)
	}
	s, err := c.Status()
	if err != nil || s.Confirmed != 0 || s.PendingBytes == 0 {
		t.Fatal(s, err)
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDiscoveredVoterTakesOverFromDeadSeed(t *testing.T) {
	var tries atomic.Int32
	transport := transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "dead.seed" {
			return nil, io.EOF
		}
		if r.URL.Host != "voter.pool.local:443" || r.URL.Scheme != "https" {
			t.Errorf("unexpected discovered endpoint %s", r.URL)
		}
		w := httptest.NewRecorder()
		switch r.URL.Path {
		case "/query":
			if tries.Add(1) == 1 {
				w.WriteHeader(409)
			} else {
				io.WriteString(w, `{"rows":[[1]]}`)
			}
		case "/write-once":
			acknowledge(w, r)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
		return w.Result(), nil
	})
	c, e := Open(Config{DisableTopology: true, Cluster: "test", Seeds: []string{"https://dead.seed"}, SpoolPath: filepath.Join(t.TempDir(), "queue"), Transport: transport})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	tk, e := c.Enqueue([]byte("cpu v=1i 1"))
	if e != nil {
		t.Fatal(e)
	}
	c.updateDiscovery("pool.local", []*net.SRV{{Target: "voter.pool.local.", Port: 443}}, nil)
	c.updateDiscovery("pool.local", nil, io.ErrUnexpectedEOF)
	ctx, done := context.WithTimeout(context.Background(), 3*time.Second)
	defer done()
	if e = c.Wait(ctx, tk); e != nil {
		t.Fatal(e)
	}
	result, e := c.Query(ctx, "SELECT COUNT(*) FROM cpu")
	if e != nil || string(result) != `{"rows":[[1]]}` || tries.Load() != 2 {
		t.Fatal(string(result), e)
	}
	c.updateDiscovery("pool.local", nil, nil)
	if want := []string{"https://dead.seed"}; !reflect.DeepEqual(want, c.peers()) {
		t.Fatal(c.peers())
	}
}
