package sim

import (
	"math"
	"math/rand"
	"sort"
)

// Allocate returns a fixed-total transaction-count plan. excludedNode >= 0 means
// that node receives zero generated transactions and the total is redistributed
// over all other nodes.
func allocate(total int, numNode int, excludedNode int, dist string, seed int64) []int {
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
