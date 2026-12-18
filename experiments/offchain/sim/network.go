package sim

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"time"
)

type linkKey struct{ from, to int }

type link struct {
	free time.Duration
	rng  *rand.Rand
}

type Traffic struct {
	Attempted      int64         `json:"attempted"`
	Delivered      int64         `json:"delivered"`
	Dropped        int64         `json:"queue_dropped"`
	AttemptedBytes int64         `json:"attempted_payload_bytes"`
	DeliveredBytes int64         `json:"delivered_payload_bytes"`
	MaxWait        time.Duration `json:"max_queue_wait_ns"`
}

// Send delivers a snapshot of the charged payload. Each directional link
// serializes sends in enqueue order. Propagation starts after serialization and
// leaves the link free for the next message. A local send bypasses the network.
func Send[T any](e *Epoch, from, to int, kind string, message T, receive func(T)) bool {
	return sendBytes(e, from, to, kind, Encode(message), receive)
}

// Broadcast serializes the same payload once; each recipient uses its own link.
func Broadcast[T any](e *Epoch, from int, recipients []int, kind string, message T, receive func(int, T)) int {
	payload := Encode(message)
	accepted := 0
	for _, recipient := range recipients {
		recipient := recipient
		if sendBytes(e, from, recipient, kind, payload, func(value T) { receive(recipient, value) }) {
			accepted++
		}
	}
	return accepted
}

func sendBytes[T any](e *Epoch, from, to int, kind string, payload []byte, receive func(T)) bool {
	n := e.Config.Nodes
	if from < 0 || from >= n || to < 0 || to >= n {
		e.Fail(fmt.Sprintf("invalid endpoints for %s: %d -> %d", kind, from, to))
		return false
	}
	if from == to {
		e.At(e.Now(), func() { decode(payload, receive) })
		return true
	}
	r := e.engine
	key := linkKey{from, to}
	if !e.Config.FullDuplex && from > to {
		key = linkKey{to, from}
	}
	l := r.links[key]
	if l == nil {
		tag := int64(key.from*n + key.to + 1)
		l = &link{rng: rand.New(rand.NewSource(e.Config.Seed ^ (tag * 6364136223846793005)))}
		r.links[key] = l
	}
	stat := e.stats.Network[kind]
	stat.Attempted++
	stat.AttemptedBytes += int64(len(payload))
	start := e.Now()
	if l.free > start {
		start = l.free
	}
	wait := start - e.Now()
	if wait > e.Config.LinkQueue {
		stat.Dropped++
		e.stats.Network[kind] = stat
		return false
	}
	if wait > stat.MaxWait {
		stat.MaxWait = wait
	}
	e.stats.Network[kind] = stat
	bits := int64(len(payload)) * 8
	// Mbps is decimal. One bit / (1 Mbit/s) is one microsecond.
	ns := (bits*1000 + int64(e.Config.LinkMbps) - 1) / int64(e.Config.LinkMbps)
	l.free = start + time.Duration(ns)
	arrives := l.free + time.Duration(80+l.rng.Intn(40))*time.Millisecond
	e.At(arrives, func() {
		stat := e.stats.Network[kind]
		stat.Delivered++
		stat.DeliveredBytes += int64(len(payload))
		e.stats.Network[kind] = stat
		r.lastDelivery = r.now
		decode(payload, receive)
	})
	return true
}

func decode[T any](payload []byte, receive func(T)) {
	var value T
	if err := json.Unmarshal(payload, &value); err != nil {
		panic(fmt.Sprintf("decode protocol value %T: %v", value, err))
	}
	receive(value)
}
