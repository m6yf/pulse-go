package pulse

import (
	"net/http"
	"testing"
)

func TestCompositeRoutingVector(t *testing.T) {
	table := routingTable{ID: make([]byte, 16)}
	for i := range table.ID {
		table.ID[i] = byte(i)
	}
	for _, pair := range [][2]string{{"timestamp", ""}, {"host", "tag"}, {"i", "integer"}, {"f", "float"}, {"b", "boolean"}, {"s", "string"}} {
		name, kind := pair[0], pair[1]
		key := [2]*string{&name, nil}
		if name != "timestamp" {
			key[1] = &kind
		}
		table.Keys = append(table.Keys, key)
	}
	m := &topology{Count: 251, Tables: map[string]routingTable{"metrics": table}}
	// The canonical key includes a negative time and integer, signed zero, an
	// escaped tag separator, and a quoted string with both a quote and a space.
	for _, line := range []string{`metrics,host=a\,b s="foo\" bar",f=-0.0,b=T,i=-17i -123`, `metrics,host=a\,b i=-17i,b=true,f=0,s="foo\" bar" -123`} {
		d, ok := routeLine(m, []byte(line))
		if !ok || d.shard != 79 {
			t.Fatalf("unexpected destination: %+v %v", d, ok)
		}
	}
	if _, ok := routeLine(m, []byte("metrics i=-17i 1")); ok {
		t.Fatal("guessed a missing shard key")
	}
}

func TestElectionDoesNotRegress(t *testing.T) {
	cfg := writerFixture(t, func(http.ResponseWriter, *http.Request) {})
	cfg.DisableTopology = true
	w, err := OpenWriter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	install := func(generation, term, leader uint64) {
		m := &topology{ClusterID: make([]byte, 16), Count: 1, Generation: generation, ordered: []string{"http://n1:80"}, Shards: map[int]shardInfo{0: {Voters: []uint64{1, 2, 3}, Term: term, Leader: leader}}}
		if err := w.c.installMap(m); err != nil {
			t.Fatal(err)
		}
	}
	install(5, 2, 1)
	install(6, 3, 0)
	install(6, 2, 1)
	if got := w.c.currentMap().Shards[0]; got.Leader != 0 || got.Term != 3 {
		t.Fatal(got)
	}
	install(6, 3, 2)
	install(6, 3, 0)
	install(5, 2, 1)
	if got := w.c.currentMap().Shards[0]; got.Leader != 2 || got.Term != 3 {
		t.Fatal(got)
	}
}
