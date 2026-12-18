package sim

import (
	"container/heap"
	"testing"
	"time"
)

func TestLinkQueuesAndPayloadSnapshot(t *testing.T) {
	for _, duplex := range []bool{true, false} {
		cfg := Config{Nodes: 3, LinkMbps: 20, FullDuplex: duplex, LinkQueue: 5 * time.Millisecond}
		r := &engine{config: cfg, links: make(map[linkKey]*link)}
		e := &Epoch{Config: cfg, engine: r, stats: EpochStats{Network: make(map[string]Traffic)}}
		message := make([]byte, 50000)
		message[0] = 7
		size := len(Encode(message))
		got := false
		if !Send(e, 0, 1, "first", message, func(wire []byte) {
			got = len(wire) == len(message) && wire[0] == 7
		}) {
			t.Fatal("an idle link should accept a large message")
		}
		message[0] = 9
		wantFree := time.Duration(size*8*1000/20) * time.Nanosecond
		if r.links[linkKey{0, 1}].free != wantFree {
			t.Fatalf("serialized at the wrong rate: %v", r.links[linkKey{0, 1}].free)
		}
		if Send(e, 0, 1, "same", []byte{1}, func([]byte) {}) {
			t.Fatal("same direction exceeded the wait budget")
		}
		if Send(e, 1, 0, "reverse", []byte{1}, func([]byte) {}) != duplex {
			t.Fatalf("reverse enqueue inconsistent with full-duplex=%t", duplex)
		}
		if !Send(e, 0, 2, "other", []byte{1}, func([]byte) {}) {
			t.Fatal("independent pairs must not share queue capacity")
		}
		for len(r.events) > 0 {
			event := heap.Pop(&r.events).(event)
			r.now = event.at
			event.run()
		}
		if !got || e.stats.Network["first"].DeliveredBytes != int64(size) ||
			e.stats.Network["same"].Dropped != 1 {
			t.Fatal("delivery snapshot or charged bytes did not match")
		}
	}
}

func TestSignaturesBindPayload(t *testing.T) {
	keys, err := createKeys(2)
	if err != nil {
		t.Fatal(err)
	}
	e := &Epoch{engine: &engine{keys: keys}}
	p := Payment{ID: 1, Epoch: 1, From: 0, To: 1, Amount: 1}
	signature := e.Sign(0, p)
	if !e.Verify(0, p, signature) || e.Verify(1, p, signature) {
		t.Fatal("valid signer was not distinguished from an unrelated signer")
	}
	p.Amount = 2
	if e.Verify(0, p, signature) {
		t.Fatal("signature accepted a modified payment amount")
	}
}
