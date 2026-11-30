package pulse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Discard one genuine quorum acknowledgement after the server commits.
type lostReceipt struct {
	armed   atomic.Bool
	dropped atomic.Bool
}

func (f *lostReceipt) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && r.URL.Path == "/write-once" && resp.StatusCode == 204 && resp.Header.Get("Pulse-Sequence") == r.Header.Get("Pulse-Sequence") && f.armed.CompareAndSwap(true, false) {
		resp.Body.Close()
		f.dropped.Store(true)
		return nil, io.ErrUnexpectedEOF
	}
	return resp, err
}

// Uses only a disposable local cluster initialized under t.TempDir.
func TestThreeVoterFailover(t *testing.T) {
	runVoters(t, os.Getenv("PULSE_TEST_OLD"), false)
}

func TestCompatibleRollingUpgrade(t *testing.T) { runVoters(t, os.Getenv("PULSE_TEST_PREVIOUS"), true) }

func runVoters(t *testing.T, old string, compatible bool) {
	newExe := os.Getenv("PULSE_TEST_SERVER")
	if old == "" || newExe == "" {
		t.Skip("set PULSE_TEST_OLD and PULSE_TEST_SERVER to run real Linux voters")
	}
	root := t.TempDir()
	base := 21760
	if s := os.Getenv("PULSE_TEST_PORT"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatal(err)
		}
		base = n
	}
	var addrs, urls []string
	for i := 0; i < 3; i++ {
		a := fmt.Sprintf("127.0.0.1:%d", base+20*i)
		addrs = append(addrs, a)
		urls = append(urls, "http://"+a)
	}
	// HTTP plus the five group listeners per voter. Detect conflicts before
	// the SDK can accidentally send a test request to the wrong process.
	for i := range addrs {
		for offset := 0; offset <= 5; offset++ {
			addr := fmt.Sprintf("127.0.0.1:%d", base+20*i+offset)
			l, e := net.Listen("tcp4", addr)
			if e != nil {
				t.Fatalf("test port %s unavailable; choose PULSE_TEST_PORT: %v", addr, e)
			}
			l.Close()
		}
	}
	cluster := filepath.Join(root, "cluster")
	seed := filepath.Join(root, "seed")
	if err := os.WriteFile(seed, []byte("local-pulse-sdk-test-seed-0123456789"), 0600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(old, "--init-sharded", cluster, "--shards", "4", "--hosts", strings.Join(addrs, ","), "--seed-file", seed).CombinedOutput(); err != nil {
		t.Fatalf("init: %v %s", err, out)
	}
	var nodes [3]*exec.Cmd
	start := func(i int, exe string) {
		cmd := exec.Command(exe, "--config", filepath.Join(cluster, fmt.Sprintf("node-%d", i+1), "config.toml"))
		f, e := os.OpenFile(filepath.Join(root, fmt.Sprintf("voter-%d.log", i+1)), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if e != nil {
			t.Fatal(e)
		}
		defer f.Close()
		cmd.Stdout = f
		cmd.Stderr = f
		if e = cmd.Start(); e != nil {
			t.Fatal(e)
		}
		nodes[i] = cmd
	}
	stop := func(i int, kill bool) {
		if nodes[i] != nil {
			if kill {
				nodes[i].Process.Kill()
			} else {
				nodes[i].Process.Signal(os.Interrupt)
			}
			nodes[i].Wait()
			nodes[i] = nil
		}
	}
	defer func() {
		for i := range nodes {
			stop(i, true)
		}
	}()
	httpClient := http.Client{Timeout: 4 * time.Second}
	api := func(i int, path, body string) (int, []byte) {
		method := "GET"
		if body != "" {
			method = "POST"
		}
		req, e := http.NewRequest(method, urls[i]+path, strings.NewReader(body))
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, e := httpClient.Do(req)
		if e != nil {
			return 0, nil
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}
	ready := func(i int) {
		until := time.Now().Add(40 * time.Second)
		for time.Now().Before(until) {
			if code, _ := api(i, "/readyz", ""); code == 200 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		b, _ := os.ReadFile(filepath.Join(root, fmt.Sprintf("voter-%d.log", i+1)))
		if len(b) > 512 {
			b = b[len(b)-512:]
		}
		t.Fatalf("node %d readiness timed out: %s", i+1, b)
	}
	for i := range nodes {
		start(i, old)
	}
	for i := range nodes {
		ready(i)
	}
	if code, b := api(0, "/admin/tables", `{"name":"sdkevents","columns":{"id":"integer"},"shard_keys":[]}`); code != 200 {
		t.Fatalf("schema %d %s", code, b)
	}
	fault := new(lostReceipt)
	cfg := Config{Transport: fault, Cluster: "sdk-trial", Seeds: urls, SpoolPath: filepath.Join(root, "queue.db")}
	client, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if client != nil {
			client.Close()
		}
	}()
	count := 0
	enqueue := func() Ticket {
		var b strings.Builder
		for i := 0; i < 20; i++ {
			fmt.Fprintf(&b, "sdkevents id=%di %d\n", count, 1700000000000000000+count)
			count++
		}
		tk, e := client.Enqueue([]byte(b.String()))
		if e != nil {
			t.Fatal(e)
		}
		return tk
	}
	wait := func(tk Ticket) {
		ctx, cancel := context.WithTimeout(context.Background(), 18*time.Second)
		defer cancel()
		if e := client.Wait(ctx, tk); e != nil {
			s, _ := client.Status()
			t.Fatalf("ticket %d: %v; status %+v", tk.Sequence, e, s)
		}
	}
	metadataLeader := func() int {
		var meta struct {
			Groups []struct {
				Raft struct {
					Leader int `json:"current_leader"`
				}
			}
		}
		code, b := api(0, "/debug/stats", "")
		if code != 200 || json.Unmarshal(b, &meta) != nil || len(meta.Groups) == 0 {
			t.Fatal("cannot identify metadata leader")
		}
		leader := meta.Groups[0].Raft.Leader - 1
		if leader < 0 || leader >= 3 {
			t.Fatal("invalid metadata leader")
		}
		return leader
	}

	var last Ticket
	if compatible {
		// Keep all traffic on the old leader until it is its turn to stop.
		// Readiness on upgraded followers must prepare them for takeover.
		leader := metadataLeader()
		if err = client.Close(); err != nil {
			t.Fatal(err)
		}
		pinned := cfg
		pinned.Seeds = []string{urls[leader]}
		client, err = Open(pinned)
		if err != nil {
			t.Fatal(err)
		}
		last = enqueue()
		wait(last)
		order := []int{(leader + 1) % 3, (leader + 2) % 3, leader}
		for _, i := range order {
			t.Logf("rolling old voter %d", i+1)
			if i == leader {
				if err = client.Close(); err != nil {
					t.Fatal(err)
				}
				client, err = Open(cfg)
				if err != nil {
					t.Fatal(err)
				}
			}
			stop(i, false)
			wait(enqueue()) // must progress before the stopped old binary is replaced
			start(i, newExe)
			ready(i)
			wait(enqueue())
		}
	} else {
		last = enqueue()
		for i := range nodes {
			last = enqueue()
			if i == 2 {
				ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
				mixedErr := client.Wait(ctx, last)
				cancel()
				if !errors.Is(mixedErr, context.DeadlineExceeded) {
					t.Fatalf("mixed versions unexpectedly resolved the batch: %v", mixedErr)
				}
				// Force the first receipt through the metadata leader alone. Otherwise
				// an incidental grant cache on a surviving ingress could mask an outage.
				if err = client.Close(); err != nil {
					t.Fatal(err)
				}
			}
			stop(i, false)
			start(i, newExe)
			ready(i)
		}
	}
	leader := metadataLeader()
	if err = client.Close(); err != nil {
		t.Fatal(err)
	}
	firstConfig := cfg
	firstConfig.Seeds = []string{urls[leader]}
	client, err = Open(firstConfig)
	if err != nil {
		t.Fatal(err)
	}
	wait(last)
	if err = client.Close(); err != nil {
		t.Fatal(err)
	}
	client, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("killing metadata leader %d after activation", leader+1)
	stopped := time.Now()
	stop(leader, true)
	fault.armed.Store(true)
	// These writes must be quorum-confirmed before the failed voter returns.
	for i := 0; i < 8; i++ {
		wait(enqueue())
		if i == 0 {
			t.Logf("first quorum-confirmed batch %.3fs after leader stop, including lost receipt replay", time.Since(stopped).Seconds())
		}
	}
	if !fault.dropped.Load() {
		t.Fatal("lost-receipt injection did not run")
	}
	readCtx, readDone := context.WithTimeout(context.Background(), 12*time.Second)
	result, err := client.Query(readCtx, "SELECT COUNT(*) FROM sdkevents")
	readDone()
	var visible struct{ Rows [][]int }
	if err != nil || json.Unmarshal(result, &visible) != nil || len(visible.Rows) != 1 || len(visible.Rows[0]) != 1 || visible.Rows[0][0] != count {
		t.Fatalf("read while leader down: %v %s", err, result)
	}

	start(leader, newExe)
	ready(leader)
	for i := range nodes {
		stop(i, false)
		wait(enqueue())
		start(i, newExe)
		ready(i)
	}
	// While quorum is lost, durable local admission continues across SDK restart.
	stop(0, true)
	stop(1, true)
	last = enqueue()
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	if err := client.Wait(ctx, last); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("confirmed without a quorum")
	}
	cancel()
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	client, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	start(1, newExe)
	wait(last) // only two voters have returned; both SDK and one voter restarted
	start(0, newExe)
	for i := range nodes {
		ready(i)
	}
	wait(last)
	for i := range nodes {
		code, b := api(i, "/query", `{"sql":"SELECT id,timestamp FROM sdkevents ORDER BY id"}`)
		var result struct{ Rows [][]int64 }
		if code != 200 || json.Unmarshal(b, &result) != nil || len(result.Rows) != count {
			t.Fatalf("node %d: code %d expected %d rows, got %d", i+1, code, count, len(result.Rows))
		}
		for j, row := range result.Rows {
			if len(row) != 2 || row[0] != int64(j) || row[1] != 1700000000000000000+int64(j) {
				t.Fatalf("node %d mismatch at row %d", i+1, j)
			}
		}
	}
	t.Logf("%d event IDs and timestamps verified once at each of three voters", count)
	if compatible {
		testRoutedWrites(t, root, urls, api, func(i int) { stop(i, true) }, client)
	}
}

// Observe the actual HTTP recipient and verify it against the Rust server's
// quorum receipt, including its independently computed shard and leader ID.
func testRoutedWrites(t *testing.T, root string, urls []string, api func(int, string, string) (int, []byte), kill func(int), reader *Client) {
	t.Helper()
	if code, b := api(0, "/admin/tables", `{"name":"sdkroute","columns":{"host":"tag","id":"integer"},"shard_keys":["host"]}`); code != 200 {
		t.Fatalf("routing schema: %d %s", code, b)
	}
	var current atomic.Pointer[topology]
	var shards atomic.Uint32
	var posts atomic.Uint32
	var dropNext atomic.Bool
	var lostSequence atomic.Uint64
	var replayed atomic.Bool
	trace := transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/write-once" {
			return http.DefaultTransport.RoundTrip(r)
		}
		b, e := r.GetBody()
		if e != nil {
			return nil, e
		}
		body, e := io.ReadAll(b)
		b.Close()
		if e != nil {
			return nil, e
		}
		resp, e := http.DefaultTransport.RoundTrip(r)
		if e != nil || resp.StatusCode != 204 {
			return resp, e
		}
		var pos struct {
			Group struct{ Shard int }
			Log   struct {
				Leader uint64 `json:"leader_node_id"`
			} `json:"log_id"`
		}
		if e = json.Unmarshal([]byte(resp.Header.Get("smts-write-position")), &pos); e != nil {
			t.Error(e)
			return resp, nil
		}
		m := current.Load()
		for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
			d, ok := routeLine(m, []byte(line))
			if !ok || d.shard != pos.Group.Shard {
				t.Errorf("client/server shard mismatch %v vs %d", d, pos.Group.Shard)
			}
		}
		seq, err := strconv.ParseUint(r.Header.Get("Pulse-Sequence"), 10, 64)
		if err != nil {
			t.Error(err)
		}
		if seq != 0 && seq == lostSequence.Load() {
			replayed.Store(true)
			return resp, nil
		}
		if pos.Log.Leader == 0 || pos.Log.Leader > 3 || urls[pos.Log.Leader-1] != "http://"+r.URL.Host {
			t.Errorf("write reached %s but committed on leader %d", r.URL.Host, pos.Log.Leader)
		}
		shards.Store(shards.Load() | (1 << pos.Group.Shard))
		posts.Add(1)
		if dropNext.CompareAndSwap(true, false) {
			lostSequence.Store(seq)
			resp.Body.Close()
			return nil, io.ErrUnexpectedEOF
		}
		return resp, nil
	})
	w, e := OpenWriter(WriterConfig{Config: Config{Seeds: urls[:1], Cluster: "routing", SpoolPath: filepath.Join(root, "routing.db"), Transport: trace, TopologyInterval: 100 * time.Millisecond}, Batch: BatchPolicy{MaxEvents: 8}})
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	waitMap := func(dead uint64) *topology {
		for ctx.Err() == nil {
			m := w.c.currentMap()
			if m != nil && len(m.Tables["sdkroute"].ID) == 16 && len(m.Nodes) == 3 && len(m.Shards) == 4 {
				ready := true
				for _, s := range m.Shards {
					if s.Leader == 0 || s.Leader == dead {
						ready = false
					}
				}
				if ready {
					current.Store(m)
					return m
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("topology did not converge")
		return nil
	}
	m := waitMap(0)
	send := func(start int) {
		for i := start; i < start+64; i++ {
			if e := w.WriteEvent([]byte(fmt.Sprintf("sdkroute,host=h%d id=%di %d", i, i, i+1))); e != nil {
				t.Fatal(e)
			}
		}
		if e := w.Flush(ctx); e != nil {
			t.Fatal(e)
		}
	}
	send(0)
	if shards.Load() != 15 {
		t.Fatalf("shards reached: %04b", shards.Load())
	}
	leader := m.Shards[0].Leader
	kill(int(leader - 1))
	waitMap(leader) // election and discovery must work while the application is idle.
	send(64)
	dropNext.Store(true)
	if e = w.WriteEvent([]byte("sdkroute,host=acklost id=128i 129")); e != nil {
		t.Fatal(e)
	}
	if e = w.Flush(ctx); e != nil || !replayed.Load() {
		t.Fatalf("lost quorum reply replay: %v", e)
	}
	result, e := reader.Query(ctx, "SELECT id FROM sdkroute ORDER BY id")
	var rows struct{ Rows [][]int }
	if e != nil || json.Unmarshal(result, &rows) != nil || len(rows.Rows) != 129 {
		t.Fatalf("routed row audit: %v %s", e, result)
	}
	for i, row := range rows.Rows {
		if len(row) != 1 || row[0] != i {
			t.Fatalf("unexpected ID at %d: %v", i, row)
		}
	}
	t.Logf("one seed, four shards, %d direct quorum receipts, 129 exact IDs across data leader %d loss and a dropped quorum receipt", posts.Load(), leader)
}
