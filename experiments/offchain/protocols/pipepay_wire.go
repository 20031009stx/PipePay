package protocols

import (
	"crypto/sha256"
	"encoding/binary"

	"fairbenchmark/sim"
)

// The simulator uses an isolated channel. A deployed channel derives its
// identifier from chain ID and contract address. Member indices start at 0.
var pipeChannel = sim.Hash(sha256.Sum256([]byte("PipePay/benchmark/v2")))

// CanonicalBytes mirrors abi.encodePacked in contracts/PipePayChannel.sol.
// Each signed type has its own tag. JSON is only the transport encoding.
type pipeBytes []byte

func (b pipeBytes) u32(n int) pipeBytes       { return binary.BigEndian.AppendUint32(b, uint32(n)) }
func (b pipeBytes) u64(n uint64) pipeBytes    { return binary.BigEndian.AppendUint64(b, n) }
func (b pipeBytes) i128(n int64) pipeBytes    { return b.u64(uint64(n >> 63)).u64(uint64(n)) }
func (b pipeBytes) hash(h sim.Hash) pipeBytes { return append(b, h[:]...) }
func (b pipeBytes) sum() sim.Hash             { return sha256.Sum256(b) }

type pipeAuthorization struct {
	Channel sim.Hash
	Payment sim.Payment
}

func (a pipeAuthorization) CanonicalBytes() []byte {
	p := a.Payment
	return pipeBytes{1}.hash(a.Channel).u64(uint64(p.Epoch)).u32(p.From).u64(p.ID).u32(p.To).i128(p.Amount)
}

type pipeRecord struct {
	Authorization      pipeAuthorization
	PayerSig, PayeeSig []byte
}

func (r pipeRecord) leaf(member int) sim.Hash {
	var direction byte
	if r.Authorization.Payment.To == member {
		direction = 1
	}
	body := pipeBytes{4, direction}.hash(sim.Digest(r.Authorization))
	return append(append(body, r.PayerSig...), r.PayeeSig...).sum()
}

type pipeBatchHeader struct {
	Channel                     sim.Hash
	Epoch, Member, Index, Count int
	Root                        sim.Hash
}

func (h pipeBatchHeader) CanonicalBytes() []byte {
	return pipeBytes{2}.hash(h.Channel).u64(uint64(h.Epoch)).u32(h.Member).u32(h.Index).u32(h.Count).hash(h.Root)
}

type pipeBatch struct {
	Header    pipeBatchHeader
	Signature []byte
	Records   []pipeRecord
}

type pipeDeclaration struct {
	Channel             sim.Hash
	Epoch, Member       int
	OutCount, InCount   int
	OutAmount, InAmount int64
	Root                sim.Hash
}

func (d pipeDeclaration) CanonicalBytes() []byte {
	return pipeBytes{3}.hash(d.Channel).u64(uint64(d.Epoch)).u32(d.Member).
		u32(d.OutCount).u32(d.InCount).i128(d.OutAmount).i128(d.InAmount).hash(d.Root)
}

type pipeSignedDeclaration struct {
	Body      pipeDeclaration
	Signature []byte
}

func (d pipeSignedDeclaration) leaf() sim.Hash {
	return append(pipeBytes{}.hash(sim.Digest(d.Body)), d.Signature...).sum()
}

type pipeCheckpoint struct {
	Channel                                      sim.Hash
	Epoch                                        int
	Predecessor, Config, Declarations, Decisions sim.Hash
	Balances                                     []int64
}

func (h pipeCheckpoint) CanonicalBytes() []byte {
	// Solidity pads signed array elements to 32 bytes in abi.encodePacked.
	values := make(pipeBytes, 0, 32*len(h.Balances))
	for _, v := range h.Balances {
		values = values.i128(v >> 63).i128(v)
	}
	return pipeBytes{6}.hash(h.Channel).u64(uint64(h.Epoch)).hash(h.Predecessor).
		hash(h.Config).hash(h.Declarations).hash(h.Decisions).hash(values.sum())
}

type pipeProposal struct{ State sim.Hash }
type pipeVote struct{ State sim.Hash }

func (p pipeProposal) CanonicalBytes() []byte { return pipeBytes{7}.hash(p.State) }
func (v pipeVote) CanonicalBytes() []byte     { return pipeBytes{8}.hash(v.State) }

type pipeSignedVote struct {
	Vote      pipeVote
	Signature []byte
}

type pipeCertificate struct {
	State pipeCheckpoint
	Votes [][]byte // member order, including the outgoing leader and successor
}

func pipeConfigDigest(e *sim.Epoch, credits []int64) sim.Hash {
	config := pipeBytes{9}.hash(pipeChannel).u32(e.Config.Nodes).sum()
	for i, credit := range credits {
		xy := e.PublicKey(i)
		row := append(pipeBytes{}.hash(config).u32(i), xy[:]...)
		config = row.i128(e.Config.InitialBalance).i128(credit).sum()
	}
	return config
}

type pipeOutcome struct {
	Position int
	Accepted bool
}

func pipeDecisionLeaf(a pipeAuthorization, accepted bool) sim.Hash {
	var flag byte
	if accepted {
		flag = 1
	}
	return pipeBytes{5, flag}.hash(sim.Digest(a)).sum()
}

// Bind the list length even when the last leaf is duplicated in an odd layer.
func pipeDecisions(count int, root sim.Hash) sim.Hash {
	return pipeBytes{}.u32(count).hash(root).sum()
}

type pipeReview struct {
	State            pipeCheckpoint
	ProposalSig      []byte
	DeclarationProof []sim.Hash
	Records          []pipeRecord
	Outcomes         []pipeOutcome
	DecisionCount    int
	DecisionProof    []sim.Hash
}
