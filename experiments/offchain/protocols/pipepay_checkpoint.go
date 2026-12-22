package protocols

import (
	"math"

	"fairbenchmark/sim"
)

type pipePaymentKey struct {
	sender int
	id     uint64
}

type pipePlan struct {
	balances            []int64
	leaves              []sim.Hash
	outcomes            [][]pipeOutcome
	committed, rejected []sim.Payment
}

// Both endpoint copies have already been reconciled. Order by key and
// canonical authorization digest. Only the first tuple per key is eligible.
func pipeProcess(opening, credits []int64, records []pipeRecord) pipePlan {
	pipeSort(records)
	result := pipePlan{balances: append([]int64(nil), opening...), outcomes: make([][]pipeOutcome, len(opening))}
	budget := make([]int64, len(opening))
	blocked := make([]bool, len(opening))
	for i, b := range opening {
		budget[i] = b + credits[i]
	}
	var last pipePaymentKey
	for i, record := range records {
		p := record.Authorization.Payment
		key := pipePaymentKey{p.From, p.ID}
		accepted := false
		if i == 0 || key != last {
			if !blocked[p.From] && p.Amount <= budget[p.From] {
				budget[p.From] -= p.Amount
				result.balances[p.From] -= p.Amount
				result.balances[p.To] += p.Amount
				result.committed = append(result.committed, p)
				accepted = true
			} else {
				blocked[p.From] = true
				result.rejected = append(result.rejected, p)
			}
		}
		last = key
		result.leaves = append(result.leaves, pipeDecisionLeaf(record.Authorization, accepted))
		outcome := pipeOutcome{Position: i, Accepted: accepted}
		result.outcomes[p.From] = append(result.outcomes[p.From], outcome)
		result.outcomes[p.To] = append(result.outcomes[p.To], outcome)
	}
	return result
}

func pipePositions(outcomes []pipeOutcome) []int {
	positions := make([]int, len(outcomes))
	for i, outcome := range outcomes {
		positions[i] = outcome.Position
	}
	return positions
}

func (s *pipeEpoch) propose(records []pipeRecord) {
	e := s.e
	reviews := make([]pipeReview, e.Config.Nodes)
	var rejected []sim.Payment
	e.CPU(s.hub, func() {
		plan := pipeProcess(s.p.opening.Balances, s.p.credits, records)
		s.committed, rejected = plan.committed, plan.rejected
		declared := make([]sim.Hash, len(s.received))
		for i, sub := range s.received {
			declared[i] = sub.declaration.leaf()
		}
		dTree, qTree := pipeBuildTree(declared), pipeBuildTree(plan.leaves)
		state := pipeCheckpoint{
			Channel: pipeChannel, Epoch: e.ID, Config: s.p.config, Predecessor: sim.Digest(s.p.opening),
			Declarations: dTree.root(), Decisions: pipeDecisions(len(records), qTree.root()), Balances: plan.balances,
		}
		sig := e.Sign(s.hub, pipeProposal{sim.Digest(state)})
		for i, sub := range s.received {
			reviews[i] = pipeReview{State: state, ProposalSig: sig,
				DeclarationProof: dTree.proof([]int{i}), Records: sub.records,
				Outcomes: plan.outcomes[i], DecisionCount: len(records),
				DecisionProof: qTree.proof(pipePositions(plan.outcomes[i]))}
		}
	}, func() {
		for _, p := range rejected {
			e.Reject(s.offer(p), "insufficient_balance")
		}
		for i, msg := range reviews {
			member := i
			if !sim.Send(e, s.hub, member, "pipepay_proposal", msg, func(wire pipeReview) {
				s.review(member, wire)
			}) {
				e.Fail("PipePay challenge required: undelivered proposal")
				return
			}
		}
	})
}

func (s *pipeEpoch) validState(member int, state pipeCheckpoint) bool {
	v := &s.p.views[member]
	if state.Channel != pipeChannel || state.Epoch != s.e.ID || state.Epoch != v.height+1 ||
		state.Config != s.p.config || state.Predecessor != v.state || len(state.Balances) != len(s.p.views) {
		return false
	}
	var total int64
	for i, b := range state.Balances {
		if b < -s.p.credits[i] || (b > 0 && total > math.MaxInt64-b) || (b < 0 && total < math.MinInt64-b) {
			return false
		}
		total += b
	}
	return total == s.p.total
}

func (s *pipeEpoch) verifyReview(member int, msg pipeReview) bool {
	e, box := s.e, &s.boxes[member]
	state := msg.State
	if !s.validState(member, state) || !e.Verify(s.hub, pipeProposal{sim.Digest(state)}, msg.ProposalSig) ||
		len(msg.Outcomes) != len(msg.Records) || len(msg.Records) != len(box.records) ||
		msg.DecisionCount < 0 || msg.DecisionCount > e.Config.Total {
		return false
	}
	root, ok := pipeProve(e.Config.Nodes, []int{member}, []sim.Hash{box.declaration.leaf()}, msg.DeclarationProof)
	if !ok || root != state.Declarations {
		return false
	}
	// The local declaration already commits to the canonical record order.
	// Comparing the signed list also detects missing or extraneous decisions.
	if pipeRecordRoot(member, msg.Records) != box.declaration.Body.Root {
		return false
	}
	leaves := make([]sim.Hash, len(msg.Records))
	balance := s.p.views[member].balance
	budget := balance + s.p.credits[member]
	var lastOutgoing uint64
	var blocked bool
	seen := make(map[pipePaymentKey]bool)
	for i, r := range msg.Records {
		a := r.Authorization
		p := a.Payment
		if !pipeValidPayment(a, e.ID, e.Config.Nodes) || (p.From != member && p.To != member) ||
			!e.Verify(p.From, a, r.PayerSig) || !e.Verify(p.To, a, r.PayeeSig) {
			return false
		}
		accepted := msg.Outcomes[i].Accepted
		leaves[i] = pipeDecisionLeaf(a, accepted)
		// A member sees its complete outgoing list in key/digest order.
		// Reject a leader that silently skips an affordable authorization
		// or uses this epoch's receipts to fund a debit.
		if p.From == member {
			first := p.ID != lastOutgoing
			expected := first && !blocked && p.Amount <= budget
			if accepted != expected {
				return false
			}
			if expected {
				budget -= p.Amount
			} else if first {
				blocked = true
			}
			lastOutgoing = p.ID
		}
		if !accepted {
			continue
		}
		key := pipePaymentKey{p.From, p.ID}
		if seen[key] {
			return false
		}
		seen[key] = true
		if p.From == member {
			if box.reservations[p.ID] != p {
				return false
			}
			balance -= p.Amount
		} else {
			if balance > math.MaxInt64-p.Amount {
				return false
			}
			balance += p.Amount
		}
	}
	if state.Balances[member] != balance {
		return false
	}
	if len(leaves) == 0 {
		return len(msg.DecisionProof) == 0 && (msg.DecisionCount != 0 || state.Decisions == pipeDecisions(0, sim.Merkle(nil)))
	}
	root, ok = pipeProve(msg.DecisionCount, pipePositions(msg.Outcomes), leaves, msg.DecisionProof)
	return ok && pipeDecisions(msg.DecisionCount, root) == state.Decisions
}

func (s *pipeEpoch) review(member int, msg pipeReview) {
	e, box := s.e, &s.boxes[member]
	var signed pipeSignedVote
	e.CPU(member, func() {
		if box.voted || !s.verifyReview(member, msg) {
			return
		}
		box.approved = sim.Digest(msg.State)
		box.voted = true
		signed.Vote = pipeVote{box.approved}
		signed.Signature = e.Sign(member, signed.Vote)
	}, func() {
		if len(signed.Signature) == 0 {
			e.Fail("PipePay challenge required: member withheld its checkpoint vote")
			return
		}
		if member == s.successor {
			s.candidate = &msg.State
		}
		if !sim.Send(e, member, s.successor, "pipepay_vote", signed, func(wire pipeSignedVote) {
			s.receiveVote(member, wire)
		}) {
			e.Fail("PipePay challenge required: missing checkpoint vote")
		}
	})
}

func (s *pipeEpoch) receiveVote(member int, signed pipeSignedVote) {
	e := s.e
	var ok bool
	e.CPU(s.successor, func() {
		ok = e.Verify(member, signed.Vote, signed.Signature)
	}, func() {
		if !ok || (s.numVotes != 0 && signed.Vote.State != s.voteDigest) {
			e.Fail("PipePay challenge required: invalid or inconsistent votes")
			return
		}
		if s.votes[member] != nil {
			return
		}
		s.voteDigest = signed.Vote.State
		s.votes[member] = signed.Signature
		s.numVotes++
		if s.numVotes == e.Config.Nodes {
			s.certify()
		}
	})
}

func (s *pipeEpoch) certify() {
	e := s.e
	var valid bool
	// All n signatures were checked as they arrived, including the
	// successor's own. Never use the leader's proposal as its vote.
	e.CPU(s.successor, func() {
		valid = s.candidate != nil && s.validState(s.successor, *s.candidate) &&
			sim.Digest(*s.candidate) == s.voteDigest
	}, func() {
		if !valid {
			e.Fail("PipePay failed to certify the proposed checkpoint")
			return
		}
		cert := pipeCertificate{State: *s.candidate, Votes: s.votes}
		s.p.opening = cert.State
		s.install(s.successor, cert.State)
		if next := s.p.epochs[e.ID+1]; next != nil {
			next.openSettlement()
		}
		others := make([]int, 0, e.Config.Nodes-1)
		for i := range s.boxes {
			if i != s.successor {
				others = append(others, i)
			}
		}
		if sim.Broadcast(e, s.successor, others, "pipepay_certificate", cert, s.receiveCertificate) != len(others) {
			e.Fail("PipePay certificate delivery failed")
		}
	})
}

func (s *pipeEpoch) verifyCertificate(member int, cert pipeCertificate) bool {
	if len(cert.Votes) != s.e.Config.Nodes || !s.validState(member, cert.State) {
		return false
	}
	vote := pipeVote{sim.Digest(cert.State)}
	box := &s.boxes[member]
	if !box.voted || box.approved != vote.State {
		return false
	}
	for signer, sig := range cert.Votes {
		if !s.e.Verify(signer, vote, sig) {
			return false
		}
	}
	return true
}

func (s *pipeEpoch) receiveCertificate(member int, cert pipeCertificate) {
	var valid bool
	s.e.CPU(member, func() {
		valid = s.verifyCertificate(member, cert)
	}, func() {
		if !valid {
			s.e.Fail("PipePay invalid checkpoint certificate")
			return
		}
		s.install(member, cert.State)
	})
}

func (s *pipeEpoch) install(member int, state pipeCheckpoint) {
	e := s.e
	if !s.p.views[member].install(&s.boxes[member], e.ID, sim.Digest(state), state.Balances[member]) {
		e.Fail("PipePay inconsistent certificate installation")
		return
	}
	s.installed++
	// Each account releases its own funds immediately on verification.
	// Count an epoch as committed only after every member has installed it.
	if s.installed != e.Config.Nodes {
		return
	}
	for _, p := range s.committed {
		e.Commit(s.offer(p))
	}
	e.RecordBalances(state.Balances)
	delete(s.p.epochs, e.ID)
	e.Done()
	if next := s.p.epochs[e.ID+1]; next != nil {
		next.tryFinalize()
	}
}
