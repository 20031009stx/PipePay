package protocols

import (
	"crypto/sha256"
	"encoding/binary"
	"math/rand"

	"fairbenchmark/sim"
)

// HyperPay models the honest in-channel transfer and checkpoint path from
// sections IV-C and IV-D. Membership and the qualified leader are fixed during
// this steady-state run. Blockchain posting, challenges, and C-VRE are outside
// the measured path. The state commitment uses a dense Merkle tree over the
// fixed participant indices, so an update hashes only the affected paths.
type hyperPay struct {
	leader    int
	committee []int
	quorum    int
	replicas  [][]int64
	active    *hyperEpoch
}

func NewHyperPay() sim.Protocol { return &hyperPay{} }

func (*hyperPay) Name() string { return "HyperPay" }

type hyperTransfer struct {
	Payment   sim.Payment `json:"payment"`
	Signature []byte      `json:"signature"`
}

type hyperTransferBody struct {
	Domain  string      `json:"domain"`
	Payment sim.Payment `json:"payment"`
}

func hyperPaymentBody(payment sim.Payment) hyperTransferBody {
	return hyperTransferBody{Domain: "hyperpay/transfer", Payment: payment}
}

type hyperReceiptBody struct {
	Domain   string        `json:"domain"`
	Transfer hyperTransfer `json:"transfer"`
	Index    int           `json:"index"`
}

type hyperReceipt struct {
	Body      hyperReceiptBody `json:"body"`
	Signature []byte           `json:"signature"`
}

type hyperCheckpoint struct {
	Domain               string   `json:"domain"`
	Epoch                int      `json:"epoch"`
	Leader               int      `json:"leader"`
	BatchTransactionRoot sim.Hash `json:"batch_transaction_root"`
	ExecutionStateRoot   sim.Hash `json:"execution_state_root"`
	StateRoot            sim.Hash `json:"state_root"`
}

type hyperProposal struct {
	Checkpoint hyperCheckpoint `json:"checkpoint"`
	Transfers  []hyperTransfer `json:"batch"`
	Executions []sim.Hash      `json:"execution_states"`
	Signature  []byte          `json:"leader_signature"`
}

type hyperVoteBody struct {
	Domain     string          `json:"domain"`
	Verifier   int             `json:"verifier"`
	Checkpoint hyperCheckpoint `json:"checkpoint"`
}

type hyperVote struct {
	Body      hyperVoteBody `json:"body"`
	Signature []byte        `json:"signature"`
}

type hyperStateBody struct {
	Domain     string          `json:"domain"`
	Checkpoint hyperCheckpoint `json:"checkpoint"`
	Balances   []int64         `json:"balances"`
}

type hyperState struct {
	Body      hyperStateBody `json:"body"`
	Signature []byte         `json:"signature"`
}

type hyperEpoch struct {
	protocol    *hyperPay
	epoch       *sim.Epoch
	base        [][]int64
	ledger      *hyperLedger
	nonces      map[uint64]struct{}
	transfers   []hyperTransfer
	executions  []sim.Hash
	txHashes    []sim.Hash
	ready       []hyperTransfer
	readyHead   int
	busy        bool
	pending     int
	closed      bool
	proposing   bool
	certified   bool
	checkpoint  hyperCheckpoint
	votes       map[int]bool
	remaining   int
	disseminate int
}

func (h *hyperPay) Start(e *sim.Epoch) {
	if h.replicas == nil {
		h.replicas = make([][]int64, e.Config.Nodes)
		for node := range h.replicas {
			h.replicas[node] = make([]int64, e.Config.Nodes)
			for account := range h.replicas[node] {
				h.replicas[node][account] = e.Config.InitialBalance
			}
		}
		// Keep the original benchmark's approximately 10% committee while
		// providing at least three eligible verifiers in small tests.
		count := (e.Config.Nodes + 9) / 10
		if count < 3 {
			count = 3
		}
		rng := rand.New(rand.NewSource(e.Config.Seed))
		h.committee = rng.Perm(e.Config.Nodes)[:count]
		h.leader = h.committee[0]
		h.quorum = (count-1)/3 + 1
	}
	// The published replicas are immutable. Capture their epoch references so
	// a late verifier never replays an old batch against a newer checkpoint.
	h.active = &hyperEpoch{
		protocol: h,
		epoch:    e,
		base:     append([][]int64(nil), h.replicas...),
		ledger:   newHyperLedger(h.replicas[h.leader]),
		nonces:   make(map[uint64]struct{}),
	}
}

func (h *hyperPay) Submit(e *sim.Epoch, p sim.Payment) {
	round := h.active
	round.pending++
	var transfer hyperTransfer
	e.CPU(p.From, func() {
		transfer = hyperTransfer{Payment: p, Signature: e.Sign(p.From, hyperPaymentBody(p))}
	}, func() {
		if !sim.Send(e, p.From, h.leader, "transfer", transfer, round.receiveTransfer) {
			e.Reject(p, "transfer_link_full")
			round.finishTransfer()
		}
	})
}

func (h *hyperPay) Close(e *sim.Epoch) {
	round := h.active
	round.closed = true
	round.maybePropose()
}

func (r *hyperEpoch) receiveTransfer(transfer hyperTransfer) {
	e, leader := r.epoch, r.protocol.leader
	p := transfer.Payment
	var valid bool
	if len(r.ready)-r.readyHead >= e.Config.CPUQueue {
		e.Reject(p, "execution_cpu_queue")
		r.finishTransfer()
		return
	}
	if !e.TryCPU(leader, func() {
		valid = validHyperPayment(p, e.ID, e.Config.Nodes) &&
			e.Verify(p.From, hyperPaymentBody(p), transfer.Signature)
	}, func() {
		if !valid {
			e.Reject(p, "invalid_signed_transfer")
			r.finishTransfer()
			return
		}
		r.ready = append(r.ready, transfer)
		r.executeNext()
	}) {
		e.Reject(p, "leader_cpu_queue")
		r.finishTransfer()
	}
}

func validHyperPayment(p sim.Payment, epoch, nodes int) bool {
	return p.Epoch == epoch && p.Amount > 0 && p.From >= 0 && p.From < nodes &&
		p.To >= 0 && p.To < nodes && p.From != p.To
}

func (r *hyperEpoch) executeNext() {
	if r.busy || r.readyHead == len(r.ready) {
		return
	}
	r.busy = true
	transfer := r.ready[r.readyHead]
	r.ready[r.readyHead] = hyperTransfer{}
	r.readyHead++
	if r.readyHead == len(r.ready) {
		r.ready = nil
		r.readyHead = 0
	}
	e, leader := r.epoch, r.protocol.leader
	p := transfer.Payment
	var receipt hyperReceipt
	var rejected string
	e.CPU(leader, func() {
		if _, duplicate := r.nonces[p.ID]; duplicate {
			rejected = "duplicate_nonce"
			return
		}
		txHash, execution, applied := r.ledger.apply(transfer)
		if !applied {
			rejected = "insufficient_epoch_balance"
			return
		}
		r.nonces[p.ID] = struct{}{}
		r.transfers = append(r.transfers, transfer)
		r.txHashes = append(r.txHashes, txHash)
		r.executions = append(r.executions, execution)
		body := hyperReceiptBody{Domain: "hyperpay/receipt", Transfer: transfer, Index: len(r.transfers) - 1}
		receipt = hyperReceipt{Body: body, Signature: e.Sign(leader, body)}
	}, func() {
		if rejected != "" {
			e.Reject(p, rejected)
		} else {
			e.Admit(p)
			r.sendReceipt(receipt)
		}
		r.busy = false
		r.finishTransfer()
		r.executeNext()
	})
}

func (r *hyperEpoch) sendReceipt(receipt hyperReceipt) {
	e, leader := r.epoch, r.protocol.leader
	p := receipt.Body.Transfer.Payment
	sim.Send(e, leader, p.From, "transfer_receipt", receipt, func(received hyperReceipt) {
		var valid bool
		e.CPU(p.From, func() {
			valid = received.Body.Domain == "hyperpay/receipt" && received.Body.Transfer.Payment == p &&
				e.Verify(leader, received.Body, received.Signature)
		}, func() {
			if !valid {
				return
			}
			e.Receipt(p)
			sim.Send(e, p.From, p.To, "transfer_notify", received, func(delivered hyperReceipt) {
				e.CPU(p.To, func() {
					valid = delivered.Body.Domain == "hyperpay/receipt" && delivered.Body.Transfer.Payment == p &&
						e.Verify(leader, delivered.Body, delivered.Signature) &&
						e.Verify(p.From, hyperPaymentBody(p), delivered.Body.Transfer.Signature)
				}, func() {
					if valid {
						e.Recipient(p)
					}
				})
			})
		})
	})
}

func (r *hyperEpoch) finishTransfer() {
	r.pending--
	r.maybePropose()
}

func (r *hyperEpoch) maybePropose() {
	if !r.closed || r.pending != 0 || r.proposing {
		return
	}
	r.proposing = true
	e, leader := r.epoch, r.protocol.leader
	var proposal hyperProposal
	e.CPU(leader, func() {
		r.checkpoint = hyperCheckpoint{
			Domain: "hyperpay/checkpoint", Epoch: e.ID, Leader: leader,
			BatchTransactionRoot: sim.Merkle(r.txHashes),
			ExecutionStateRoot:   sim.Merkle(r.executions),
			StateRoot:            r.ledger.root(),
		}
		proposal = hyperProposal{
			Checkpoint: r.checkpoint, Transfers: r.transfers, Executions: r.executions,
			Signature: e.Sign(leader, r.checkpoint),
		}
	}, func() {
		r.votes = make(map[int]bool)
		r.remaining = sim.Broadcast(e, leader, r.protocol.committee[1:], "checkpoint_proposal", proposal, r.verifyProposal)
		r.checkQuorum()
	})
}

func (r *hyperEpoch) verifyProposal(verifier int, proposal hyperProposal) {
	e, leader := r.epoch, r.protocol.leader
	var vote hyperVote
	e.CPU(verifier, func() {
		if r.replay(verifier, proposal) {
			body := hyperVoteBody{Domain: "hyperpay/checkpoint-vote", Verifier: verifier, Checkpoint: proposal.Checkpoint}
			vote = hyperVote{Body: body, Signature: e.Sign(verifier, body)}
		}
	}, func() {
		if len(vote.Signature) == 0 || !sim.Send(e, verifier, leader, "checkpoint_vote", vote, func(received hyperVote) {
			r.receiveVote(verifier, received)
		}) {
			r.remaining--
			r.checkQuorum()
		}
	})
}

func (r *hyperEpoch) replay(verifier int, proposal hyperProposal) bool {
	e, leader := r.epoch, r.protocol.leader
	checkpoint := proposal.Checkpoint
	if checkpoint.Domain != "hyperpay/checkpoint" || checkpoint.Epoch != e.ID || checkpoint.Leader != leader ||
		len(proposal.Transfers) != len(proposal.Executions) || !e.Verify(leader, checkpoint, proposal.Signature) {
		return false
	}
	ledger := newHyperLedger(r.base[verifier])
	seen := make(map[uint64]struct{}, len(proposal.Transfers))
	txHashes := make([]sim.Hash, 0, len(proposal.Transfers))
	for i, transfer := range proposal.Transfers {
		p := transfer.Payment
		if _, duplicate := seen[p.ID]; duplicate || !validHyperPayment(p, e.ID, e.Config.Nodes) ||
			!e.Verify(p.From, hyperPaymentBody(p), transfer.Signature) {
			return false
		}
		seen[p.ID] = struct{}{}
		txHash, execution, applied := ledger.apply(transfer)
		if !applied || execution != proposal.Executions[i] {
			return false
		}
		txHashes = append(txHashes, txHash)
	}
	return sim.Merkle(txHashes) == checkpoint.BatchTransactionRoot &&
		sim.Merkle(proposal.Executions) == checkpoint.ExecutionStateRoot && ledger.root() == checkpoint.StateRoot
}

func (r *hyperEpoch) receiveVote(verifier int, vote hyperVote) {
	e, leader := r.epoch, r.protocol.leader
	var valid bool
	e.CPU(leader, func() {
		valid = vote.Body.Domain == "hyperpay/checkpoint-vote" && vote.Body.Verifier == verifier &&
			vote.Body.Checkpoint == r.checkpoint && e.Verify(verifier, vote.Body, vote.Signature)
	}, func() {
		r.remaining--
		if valid {
			r.votes[verifier] = true
		}
		r.checkQuorum()
	})
}

func (r *hyperEpoch) checkQuorum() {
	if r.certified {
		return
	}
	if len(r.votes)+r.remaining < r.protocol.quorum {
		r.epoch.Fail("HyperPay checkpoint could not obtain its verifier quorum")
		return
	}
	if len(r.votes) < r.protocol.quorum {
		return
	}
	r.certified = true
	for _, transfer := range r.transfers {
		r.epoch.Commit(transfer.Payment)
	}
	r.epoch.RecordBalances(r.ledger.balances)
	r.broadcastState()
}

func (r *hyperEpoch) broadcastState() {
	e, h := r.epoch, r.protocol
	var state hyperState
	e.CPU(h.leader, func() {
		body := hyperStateBody{
			Domain: "hyperpay/new-epoch", Checkpoint: r.checkpoint,
			Balances: append([]int64(nil), r.ledger.balances...),
		}
		state = hyperState{Body: body, Signature: e.Sign(h.leader, body)}
	}, func() {
		recipients := make([]int, e.Config.Nodes)
		for node := range recipients {
			recipients[node] = node
		}
		r.disseminate = sim.Broadcast(e, h.leader, recipients, "new_epoch_state", state, r.receiveState)
		if r.disseminate != len(recipients) {
			e.Fail("HyperPay new-epoch state could not be queued")
		}
	})
}

func (r *hyperEpoch) receiveState(recipient int, state hyperState) {
	e, h := r.epoch, r.protocol
	var valid bool
	e.CPU(recipient, func() {
		valid = state.Body.Domain == "hyperpay/new-epoch" && state.Body.Checkpoint == r.checkpoint &&
			len(state.Body.Balances) == e.Config.Nodes && e.Verify(h.leader, state.Body, state.Signature) &&
			newHyperLedger(state.Body.Balances).root() == state.Body.Checkpoint.StateRoot
	}, func() {
		if !valid {
			e.Fail("invalid HyperPay new-epoch state")
			return
		}
		h.replicas[recipient] = state.Body.Balances
		r.disseminate--
		if r.disseminate == 0 {
			e.Done()
		}
	})
}

// Receipts can be issued in parallel, but each transfer modifies one ordered
// state history. The spendable budget is the previous epoch's balance.
type hyperLedger struct {
	balances  []int64
	spendable []int64
	base      int
	nodes     []sim.Hash
}

func newHyperLedger(balances []int64) *hyperLedger {
	base := 1
	for base < len(balances) {
		base *= 2
	}
	ledger := &hyperLedger{
		balances: append([]int64(nil), balances...), spendable: append([]int64(nil), balances...),
		base: base, nodes: make([]sim.Hash, base*2),
	}
	for node, balance := range balances {
		ledger.nodes[base+node] = hyperAccountHash(node, balance)
	}
	for i := base - 1; i > 0; i-- {
		ledger.nodes[i] = hyperJoin(ledger.nodes[2*i], ledger.nodes[2*i+1])
	}
	return ledger
}

func (l *hyperLedger) root() sim.Hash { return l.nodes[1] }

func hyperAccountHash(node int, balance int64) sim.Hash {
	var data [16]byte
	binary.BigEndian.PutUint64(data[:8], uint64(node))
	binary.BigEndian.PutUint64(data[8:], uint64(balance))
	return sha256.Sum256(data[:])
}

func hyperJoin(a, b sim.Hash) sim.Hash {
	var data [64]byte
	copy(data[:32], a[:])
	copy(data[32:], b[:])
	return sha256.Sum256(data[:])
}

func (l *hyperLedger) set(node int, balance int64) {
	l.balances[node] = balance
	i := l.base + node
	l.nodes[i] = hyperAccountHash(node, balance)
	for i /= 2; i > 0; i /= 2 {
		l.nodes[i] = hyperJoin(l.nodes[2*i], l.nodes[2*i+1])
	}
}

func (l *hyperLedger) apply(transfer hyperTransfer) (txHash, execution sim.Hash, applied bool) {
	p := transfer.Payment
	if l.spendable[p.From] < p.Amount {
		return txHash, execution, false
	}
	before := l.root()
	l.spendable[p.From] -= p.Amount
	l.set(p.From, l.balances[p.From]-p.Amount)
	l.set(p.To, l.balances[p.To]+p.Amount)
	after := l.root()
	txHash = sim.Digest(transfer)
	var state [96]byte
	copy(state[:32], before[:])
	copy(state[32:64], after[:])
	copy(state[64:], txHash[:])
	return txHash, sha256.Sum256(state[:]), true
}
