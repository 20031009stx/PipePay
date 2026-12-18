package benchload

import (
	"math"
	"math/rand"
	"sort"
	"time"
)

type EpochResult struct {
	Epoch           int     `json:"epoch"`
	LeaderID        int     `json:"leader_id"`
	Offered         int     `json:"offered"`
	Finished        int     `json:"finished"`
	DurationSeconds float64 `json:"duration_seconds"`
	TPS             float64 `json:"tps"`
	Counts          []int   `json:"counts"`
}

type Result struct {
	Scheme          string        `json:"scheme"`
	Distribution    string        `json:"distribution"`
	NumNode         int           `json:"num_node"`
	Epochs          int           `json:"epochs"`
	TradingSeconds  int           `json:"trading_seconds"`
	TotalTxPerEpoch int           `json:"total_tx_per_epoch"`
	FinishedTotal   int           `json:"finished_total"`
	AvgFinished     float64       `json:"avg_finished"`
	AvgTPS          float64       `json:"avg_tps"`
	PerEpoch        []EpochResult `json:"per_epoch"`
}

func NormalizeDist(dist string) string {
	switch dist {
	case "uniform", "gaussian", "poisson":
		return dist
	default:
		return "uniform"
	}
}

func BoundedCap(v int) int {
	if v < 16 {
		return 16
	}
	// Keep buffers bounded. High-load experiments now use offered TPS,
	// so totalTxPerEpoch can be hundreds of thousands or more. Sizing every
	// per-node channel by the whole epoch load would create huge memory pressure
	// and hide protocol bottlenecks.
	if v > 8192 {
		return 8192
	}
	return v
}

func ChannelCap(count int) int {
	// Task channels are per node, so allow a slightly larger local buffer while
	// still preventing unbounded memory growth under heavy offered load.
	capHint := count + 16
	if capHint < 128 {
		capHint = 128
	}
	if capHint > 16384 {
		capHint = 16384
	}
	return capHint
}

func TargetCap(totalTx int, numNode int) int {
	if numNode <= 0 {
		numNode = 1
	}
	perNode := totalTx / numNode
	// Use a per-node-based channel hint instead of the full epoch load.
	// Blocking on full channels is intentional under overload: it models
	// backpressure and lets completion count reflect throughput capacity.
	v := perNode*2 + 1024
	if v < 2048 {
		v = 2048
	}
	return BoundedCap(v)
}

func InitialBalance(totalTx int, epochs int) int {
	v := totalTx*epochs*2 + 1_000_000
	if v < 1_000_000 {
		v = 1_000_000
	}
	return v
}

func Feed(ch chan<- struct{}, count int) {
	for i := 0; i < count; i++ {
		ch <- struct{}{}
	}
}

// Allocate returns a fixed-total transaction-count plan. excludedNode >= 0 means
// that node receives zero generated transactions and the total is redistributed
// over all other nodes.
func Allocate(total int, numNode int, excludedNode int, dist string, seed int64) []int {
	counts := make([]int, numNode)
	if total <= 0 || numNode <= 0 {
		return counts
	}
	active := make([]int, 0, numNode)
	for i := 0; i < numNode; i++ {
		if i == excludedNode {
			continue
		}
		active = append(active, i)
	}
	if len(active) == 0 {
		return counts
	}

	dist = NormalizeDist(dist)
	if dist == "uniform" {
		base := total / len(active)
		rem := total % len(active)
		for pos, nodeID := range active {
			counts[nodeID] = base
			if pos < rem {
				counts[nodeID]++
			}
		}
		return counts
	}

	rng := rand.New(rand.NewSource(seed))
	weights := make([]float64, len(active))
	mean := float64(total) / float64(len(active))
	for i := range weights {
		switch dist {
		case "gaussian":
			std := math.Max(mean*0.50, 1.0)
			v := rng.NormFloat64()*std + mean
			if v < 0 {
				v = 0
			}
			weights[i] = v
		case "poisson":
			weights[i] = float64(poisson(rng, mean))
		}
	}
	allocated := normalizeWeights(total, weights)
	for i, nodeID := range active {
		counts[nodeID] = allocated[i]
	}
	return counts
}

func poisson(rng *rand.Rand, lambda float64) int {
	if lambda <= 0 {
		return 0
	}
	if lambda < 30.0 {
		l := math.Exp(-lambda)
		k := 0
		p := 1.0
		for p > l {
			k++
			p *= rng.Float64()
		}
		return k - 1
	}
	v := rng.NormFloat64()*math.Sqrt(lambda) + lambda
	if v < 0 {
		return 0
	}
	return int(math.Round(v))
}

func normalizeWeights(total int, weights []float64) []int {
	out := make([]int, len(weights))
	if total <= 0 || len(weights) == 0 {
		return out
	}
	sum := 0.0
	for _, w := range weights {
		if w > 0 {
			sum += w
		}
	}
	if sum <= 0 {
		base := total / len(weights)
		rem := total % len(weights)
		for i := range out {
			out[i] = base
			if i < rem {
				out[i]++
			}
		}
		return out
	}

	type fracItem struct {
		idx  int
		frac float64
	}
	fracs := make([]fracItem, len(weights))
	used := 0
	for i, w := range weights {
		if w < 0 {
			w = 0
		}
		exact := float64(total) * w / sum
		floor := int(math.Floor(exact))
		out[i] = floor
		used += floor
		fracs[i] = fracItem{idx: i, frac: exact - float64(floor)}
	}
	sort.Slice(fracs, func(i, j int) bool { return fracs[i].frac > fracs[j].frac })
	for i := 0; used < total; i++ {
		out[fracs[i%len(fracs)].idx]++
		used++
	}
	for i := len(fracs) - 1; used > total && i >= 0; i-- {
		idx := fracs[i].idx
		if out[idx] > 0 {
			out[idx]--
			used--
		}
	}
	return out
}

func Aggregate(scheme, dist string, n, e, totalTx int, epochs []EpochResult) Result {
	res := Result{
		Scheme:          scheme,
		Distribution:    NormalizeDist(dist),
		NumNode:         n,
		Epochs:          len(epochs),
		TradingSeconds:  e,
		TotalTxPerEpoch: totalTx,
		PerEpoch:        epochs,
	}
	if len(epochs) == 0 {
		return res
	}
	sumTPS := 0.0
	for _, ep := range epochs {
		res.FinishedTotal += ep.Finished
		sumTPS += ep.TPS
	}
	res.AvgFinished = float64(res.FinishedTotal) / float64(len(epochs))
	res.AvgTPS = sumTPS / float64(len(epochs))
	return res
}

func NowSeed(seed int64) int64 {
	if seed != 0 {
		return seed
	}
	return time.Now().UnixNano()
}

// FeedPaced sends count tasks approximately evenly over duration. It intentionally
// does not close the channel because several protocol loops read from taskChan
// without checking the closed-channel ok flag.
func FeedPaced(ch chan<- struct{}, count int, duration time.Duration) {
	if count <= 0 {
		return
	}
	if duration <= 0 {
		Feed(ch, count)
		return
	}
	interval := duration / time.Duration(count)
	if interval <= 0 {
		interval = time.Microsecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for i := 0; i < count; i++ {
		<-ticker.C
		ch <- struct{}{}
	}
}
