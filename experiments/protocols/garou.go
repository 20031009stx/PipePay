package protocols

import (
	"sort"

	"fairbenchmark/sim"
)

// NewGarou models the normal path in Garou §III-C. Funds received in an epoch
// become spendable in the next one. Disputes and on-chain operations are outside
// this single-channel experiment.
func NewGarou() sim.Protocol { return &garou{} }

type garou struct {
	balances []int64
	current  *garouEpoch
}

type garouTicket struct {
	Payment sim.Payment
	Serial  uint64
	Leader  int
}

type garouOffer struct {
	Ticket    garouTicket
	LeaderSig []byte
	PayerSig  []byte
}

type garouTransfer struct {
	Offer    garouOffer
	PayeeSig []byte
}

type garouState struct {
	Epoch      int
	Leader     int
	NextLeader int
	Balances   []int64
	Roots      []sim.Hash
}

type garouVote struct {
	Epoch     int
	Digest    sim.Hash
	Signer    int
	Signature []byte
}

type garouCertificate struct {
	State garouState
	Votes []garouVote
}

type garouEpoch struct {
	g        *garou
	e        *sim.Epoch
	leader   int
	serial   uint64
	budget   []int64
	local    [][]garouTransfer
	accepted []garouTransfer
	pending  int
	closing  bool
	sealing  bool
}

// Garou derives the leader from the hash of the XOR of the opening balances.
func garouLeader(balances []int64) int {
	var xor uint64
	for _, balance := range balances {
		xor ^= uint64(balance)
	}
	digest := sim.Digest(xor)
	leader := 0
	for _, b := range digest {
		leader = (256*leader + int(b)) % len(balances)
	}
	return leader
}

func (g *garou) Name() string { return "Garou" }

func (g *garou) Start(e *sim.Epoch) {
	if g.balances == nil {
		g.balances = make([]int64, e.Config.Nodes)
		for node := range g.balances {
			g.balances[node] = e.Config.InitialBalance
		}
	}
	g.current = &garouEpoch{
		g: g, e: e, leader: garouLeader(g.balances),
		budget: append([]int64(nil), g.balances...),
		local:  make([][]garouTransfer, e.Config.Nodes),
	}
}

func (g *garou) Submit(e *sim.Epoch, p sim.Payment) {
	r := g.current
	r.pending++
	if !sim.Send(e, p.From, r.leader, "garou/id-request", p, r.issue) {
		r.failedPayment(p, "id_request_queue")
	}
}

func (g *garou) Close(e *sim.Epoch) {
	r := g.current
	r.closing = true
	r.maybeSeal()
}

func (r *garouEpoch) failedPayment(p sim.Payment, reason string) {
	if r.e.IsDone() {
		return
	}
	r.e.Reject(p, reason)
	r.paymentFinished()
}

func (r *garouEpoch) paymentFinished() {
	r.pending--
	r.maybeSeal()
}

func (r *garouEpoch) issue(p sim.Payment) {
	e := r.e
	if e.IsDone() {
		return
	}
	if p.Epoch != e.ID || p.From < 0 || p.From >= len(r.budget) || p.To < 0 ||
		p.To >= len(r.budget) || p.From == p.To || p.Amount <= 0 {
		r.failedPayment(p, "invalid_payment")
		return
	}
	if r.budget[p.From] < p.Amount {
		r.failedPayment(p, "insufficient_opening_balance")
		return
	}
	r.budget[p.From] -= p.Amount
	r.serial++
	ticket := garouTicket{Payment: p, Serial: r.serial, Leader: r.leader}
	offer := garouOffer{Ticket: ticket}
	if !e.TryCPU(r.leader, func() {
		offer.LeaderSig = e.Sign(r.leader, ticket)
	}, func() {
		if !sim.Send(e, r.leader, p.From, "garou/id-reply", offer, r.signPayer) {
			r.failedPayment(p, "id_reply_queue")
		}
	}) {
		r.budget[p.From] += p.Amount
		r.failedPayment(p, "leader_cpu_queue")
	}
}

func (r *garouEpoch) signPayer(offer garouOffer) {
	e := r.e
	p := offer.Ticket.Payment
	e.CPU(p.From, func() {
		offer.PayerSig = e.Sign(p.From, offer.Ticket)
	}, func() {
		if !sim.Send(e, p.From, p.To, "garou/payment-request", offer, r.signPayee) {
			r.failedPayment(p, "payment_request_queue")
		}
	})
}

func (r *garouEpoch) signPayee(offer garouOffer) {
	e := r.e
	p := offer.Ticket.Payment
	tx := garouTransfer{Offer: offer}
	e.CPU(p.To, func() {
		if offer.Ticket.Leader == r.leader &&
			e.Verify(r.leader, offer.Ticket, offer.LeaderSig) &&
			e.Verify(p.From, offer.Ticket, offer.PayerSig) {
			tx.PayeeSig = e.Sign(p.To, offer.Ticket)
		}
	}, func() {
		if len(tx.PayeeSig) == 0 {
			r.failedPayment(p, "invalid_offer")
			return
		}
		r.local[p.To] = append(r.local[p.To], tx)
		e.Recipient(p)
		if !sim.Send(e, p.To, p.From, "garou/payment-reply", tx, r.submitSigned) {
			r.failedPayment(p, "payment_reply_queue")
		}
	})
}

func (r *garouEpoch) submitSigned(tx garouTransfer) {
	e := r.e
	p := tx.Offer.Ticket.Payment
	valid := false
	e.CPU(p.From, func() {
		valid = e.Verify(p.To, tx.Offer.Ticket, tx.PayeeSig)
	}, func() {
		if !valid {
			r.failedPayment(p, "invalid_payee_signature")
			return
		}
		r.local[p.From] = append(r.local[p.From], tx)
		e.Receipt(p)
		if !sim.Send(e, p.From, r.leader, "garou/completed-payment", tx, r.accept) {
			r.failedPayment(p, "payment_submit_queue")
		}
	})
}

func (r *garouEpoch) accept(tx garouTransfer) {
	e := r.e
	ticket := tx.Offer.Ticket
	p := ticket.Payment
	valid := false
	e.CPU(r.leader, func() {
		valid = ticket.Leader == r.leader &&
			e.Verify(r.leader, ticket, tx.Offer.LeaderSig) &&
			e.Verify(p.From, ticket, tx.Offer.PayerSig) &&
			e.Verify(p.To, ticket, tx.PayeeSig)
	}, func() {
		if !valid {
			r.failedPayment(p, "invalid_completed_payment")
			return
		}
		r.accepted = append(r.accepted, tx)
		e.Admit(p)
		r.paymentFinished()
	})
}

func garouRoot(records []garouTransfer) sim.Hash {
	sort.Slice(records, func(i, j int) bool {
		return records[i].Offer.Ticket.Serial < records[j].Offer.Ticket.Serial
	})
	leaves := make([]sim.Hash, len(records))
	for i, record := range records {
		leaves[i] = sim.Digest(record)
	}
	return sim.Merkle(leaves)
}

func (r *garouEpoch) maybeSeal() {
	e := r.e
	if !r.closing || r.sealing || r.pending != 0 || e.IsDone() {
		return
	}
	r.sealing = true
	n := len(r.budget)
	state := garouState{Epoch: e.ID, Leader: r.leader,
		Balances: append([]int64(nil), r.g.balances...), Roots: make([]sim.Hash, n)}
	e.CPU(r.leader, func() {
		records := make([][]garouTransfer, n)
		for _, tx := range r.accepted {
			p := tx.Offer.Ticket.Payment
			records[p.From] = append(records[p.From], tx)
			records[p.To] = append(records[p.To], tx)
			state.Balances[p.From] -= p.Amount
			state.Balances[p.To] += p.Amount
		}
		for node := range records {
			state.Roots[node] = garouRoot(records[node])
		}
		state.NextLeader = garouLeader(state.Balances)
	}, func() {
		votes := make([]garouVote, n)
		received := 0
		digest := sim.Digest(state)
		for node := 0; node < n; node++ {
			member := node
			if !sim.Send(e, r.leader, member, "garou/state-proposal", state, func(proposal garouState) {
				r.vote(member, proposal, func(v garouVote) {
					valid := false
					e.CPU(r.leader, func() {
						valid = v.Signer == member && v.Epoch == e.ID && v.Digest == digest &&
							e.Verify(member, v.Digest, v.Signature)
					}, func() {
						if !valid {
							e.Fail("garou rejected state vote")
							return
						}
						votes[member] = v
						received++
						if received == n {
							r.finish(garouCertificate{State: state, Votes: votes})
						}
					})
				})
			}) {
				e.Fail("garou state proposal queue full")
				return
			}
		}
	})
}

func (r *garouEpoch) vote(member int, state garouState, receive func(garouVote)) {
	e := r.e
	vote := garouVote{Epoch: state.Epoch, Signer: member}
	e.CPU(member, func() {
		if state.Epoch != e.ID || state.Leader != r.leader || len(state.Balances) != len(r.local) ||
			len(state.Roots) != len(r.local) {
			return
		}
		balance := r.g.balances[member]
		for _, tx := range r.local[member] {
			p := tx.Offer.Ticket.Payment
			if p.From == member {
				balance -= p.Amount
			}
			if p.To == member {
				balance += p.Amount
			}
		}
		var opening, ending int64
		for i, b := range state.Balances {
			if b < 0 {
				return
			}
			opening += r.g.balances[i]
			ending += b
		}
		if balance == state.Balances[member] && opening == ending &&
			garouLeader(state.Balances) == state.NextLeader &&
			garouRoot(r.local[member]) == state.Roots[member] {
			vote.Digest = sim.Digest(state)
			vote.Signature = e.Sign(member, vote.Digest)
		}
	}, func() {
		if len(vote.Signature) == 0 {
			e.Fail("garou member could not verify epoch state")
			return
		}
		if !sim.Send(e, member, r.leader, "garou/state-vote", vote, receive) {
			e.Fail("garou state vote queue full")
		}
	})
}

func (r *garouEpoch) finish(cert garouCertificate) {
	e := r.e
	delivered := 0
	for node := range r.local {
		member := node
		if !sim.Send(e, r.leader, member, "garou/state-confirm", cert, func(got garouCertificate) {
			valid := false
			e.CPU(member, func() {
				digest := sim.Digest(got.State)
				if len(got.Votes) != len(r.local) || got.State.Epoch != e.ID {
					return
				}
				for i, vote := range got.Votes {
					if vote.Epoch != e.ID || vote.Signer != i || vote.Digest != digest ||
						!e.Verify(i, digest, vote.Signature) {
						return
					}
				}
				valid = true
			}, func() {
				if !valid {
					e.Fail("garou invalid final certificate")
					return
				}
				delivered++
				if delivered == len(r.local) {
					r.g.balances = cert.State.Balances
					for _, tx := range r.accepted {
						e.Commit(tx.Offer.Ticket.Payment)
					}
					e.RecordBalances(cert.State.Balances)
					e.Done()
				}
			})
		}) {
			e.Fail("garou state confirmation queue full")
			return
		}
	}
}
