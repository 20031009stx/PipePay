package sim

import (
	"encoding/binary"
	"math/rand"
	"time"
)

// All four protocols receive the same trace. Under equal-collateral rotation,
// the current PipePay hub is excluded from both endpoints in every run.
func (e *Epoch) scheduleWorkload() {
	excluded := (e.ID - 1) % e.Config.Nodes
	seed := int64(mixSeed(uint64(e.Config.Seed) ^ mixSeed(uint64(e.ID))))
	counts := allocate(e.Config.Total, e.Config.Nodes, excluded, e.Config.Dist, seed)
	for from, count := range counts {
		if count != 0 {
			e.schedulePayer(from, count, excluded, seed)
		}
	}
}

// Mix both identifiers before deriving an epoch seed. Successive run seeds
// must not reuse one another's epoch streams when the epoch index increases.
func mixSeed(value uint64) uint64 {
	value += 0x9e3779b97f4a7c15
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}

func (e *Epoch) schedulePayer(from, count, excluded int, seed int64) {
	rng := rand.New(rand.NewSource(seed ^ (int64(from+1) * 6364136223846793005)))
	phase := rng.Float64()
	position := 0
	nextTime := func() time.Duration {
		return e.Start + time.Duration(float64(e.Config.Window)*(float64(position)+phase)/float64(count))
	}
	var submit func()
	submit = func() {
		to := rng.Intn(e.Config.Nodes - 2)
		lo, hi := from, excluded
		if hi < lo {
			lo, hi = hi, lo
		}
		if to >= lo {
			to++
		}
		if to >= hi {
			to++
		}
		i := e.stats.Offered
		p := Payment{ID: uint64(e.ID-1)*uint64(e.Config.Total) + uint64(i+1), Epoch: e.ID, From: from, To: to, Amount: 1}
		e.stats.Offered++
		e.flags[i] |= offeredFlag
		e.offerTime[i] = e.Now()
		var record [40]byte
		binary.LittleEndian.PutUint64(record[0:8], p.ID)
		binary.LittleEndian.PutUint64(record[8:16], uint64(p.From))
		binary.LittleEndian.PutUint64(record[16:24], uint64(p.To))
		binary.LittleEndian.PutUint64(record[24:32], uint64(p.Amount))
		binary.LittleEndian.PutUint64(record[32:40], uint64(e.Now()-e.Start))
		e.trace.Write(record[:])
		e.engine.protocol.Submit(e, p)
		position++
		if position < count {
			e.At(nextTime(), submit)
		}
	}
	e.At(nextTime(), submit)
}
