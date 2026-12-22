package protocols

import "fairbenchmark/sim"

// Store the levels once at the leader. Per-member proofs omit siblings
// already known to the member, including duplicated odd leaves.
type pipeTree [][]sim.Hash

func pipeBuildTree(leaves []sim.Hash) pipeTree {
	tree := pipeTree{leaves}
	for len(leaves) > 1 {
		next := make([]sim.Hash, (len(leaves)+1)/2)
		for i := range next {
			j := 2*i + 1
			if j == len(leaves) {
				j--
			}
			next[i] = sim.MerklePair(leaves[2*i], leaves[j])
		}
		leaves = next
		tree = append(tree, next)
	}
	return tree
}

func (tree pipeTree) root() sim.Hash {
	if len(tree[0]) == 0 {
		return sim.Merkle(nil)
	}
	return tree[len(tree)-1][0]
}

func (tree pipeTree) proof(positions []int) []sim.Hash {
	var proof []sim.Hash
	indices := append([]int(nil), positions...)
	for _, level := range tree[:len(tree)-1] {
		next := indices[:0]
		for i := 0; i < len(indices); i++ {
			k := indices[i]
			sibling := k ^ 1
			if i+1 < len(indices) && indices[i+1] == sibling {
				i++
			} else if sibling < len(level) {
				proof = append(proof, level[sibling])
			}
			next = append(next, k/2)
		}
		indices = next
	}
	return proof
}

// Inputs are in strictly increasing leaf order. Consume exactly the
// supplied siblings; no unbound suffixes or out-of-range positions.
func pipeProve(count int, positions []int, leaves, proof []sim.Hash) (sim.Hash, bool) {
	if count < 1 || count > 1<<32-1 || len(positions) == 0 || len(positions) != len(leaves) {
		return sim.Hash{}, false
	}
	for i, k := range positions {
		if k < 0 || k >= count || (i > 0 && k <= positions[i-1]) {
			return sim.Hash{}, false
		}
	}
	indices := append([]int(nil), positions...)
	values := append([]sim.Hash(nil), leaves...)
	for count > 1 {
		w := 0
		for i := 0; i < len(indices); i++ {
			k, left := indices[i], values[i]
			right := left
			if i+1 < len(indices) && indices[i+1] == k^1 {
				i++
				right = values[i]
			} else if k^1 < count {
				if len(proof) == 0 {
					return sim.Hash{}, false
				}
				right, proof = proof[0], proof[1:]
				if k&1 != 0 {
					left, right = right, left
				}
			}
			indices[w], values[w] = k/2, sim.MerklePair(left, right)
			w++
		}
		count = (count + 1) / 2
		indices, values = indices[:w], values[:w]
	}
	return values[0], len(proof) == 0
}
