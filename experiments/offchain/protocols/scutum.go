package protocols

import (
	"sort"

	"fairbenchmark/sim"
)

// NewScutumPay models the established-channel path of ScutumPay §III. The
// two supervisors stay in office during the honest steady-state experiment.
// Payers are distributed deterministically between them. Fees are set to zero
// and wireless service delivery, routing and on-chain review are outside this
// measurement.
func NewScutumPay() sim.Protocol { return &scutum{} }

type scutum struct {
	balances []int64
	current  *scutumEpoch
}

type scutumRequest struct {
	Payment     sim.Payment
	SubmittedNS int64
	Supervisor  int
}

type scutumSignedRequest struct {
	Request  scutumRequest
	PayerSig []byte
}

type scutumProposal struct {
	Transfer scutumSignedRequest
	Primary  int
	Backup   int
}

type scutumSync struct {
	Proposal scutumProposal
	Sig      []byte
}

type scutumAcknowledgement struct {
	Epoch int
	ID    uint64
	Hash  sim.Hash
	By    int
}

type scutumAck struct {
	Body scutumAcknowledgement
	Sig  []byte
}

type scutumRecord struct {
	Sync scutumSync
	Ack  scutumAck
}

type scutumStatus struct {
	Payment    sim.Payment
	RecordHash sim.Hash
}

type scutumState struct {
	Epoch       int
	Balances    []int64
	RecordCount int
	RecordRoot  sim.Hash
}

type scutumStateMessage struct {
	State scutumState
	SigA  []byte
	SigB  []byte
}

type scutumStateVote struct {
	Epoch      int
	Member     int
	Checkpoint sim.Hash
	Signature  []byte
}

type scutumEntry struct {
	payment sim.Payment
	hash    sim.Hash
}

type scutumEpoch struct {
	s                 *scutum
	e                 *sim.Epoch
	replica           [2][]int64
	records           [2][]scutumEntry
	reserved          []int64
	members           []int
	memberBalance     []int64
	memberRecordCount []int
	payments          []sim.Payment
	pending           int
	noticesPending    int
	closing           bool
	sealing           bool
}

func (s *scutum) Name() string { return "ScutumPay" }

func (s *scutum) Start(e *sim.Epoch) {
	n := e.Config.Nodes
	if s.balances == nil {
		s.balances = make([]int64, n)
		for node := range s.balances {
			s.balances[node] = e.Config.InitialBalance
		}
	}
	r := &scutumEpoch{
		s: s, e: e, reserved: make([]int64, n),
		memberBalance:     append([]int64(nil), s.balances...),
		memberRecordCount: make([]int, n),
	}
	for i := range r.replica {
		r.replica[i] = append([]int64(nil), s.balances...)
	}
	for n := 2; n < len(s.balances); n++ {
		r.members = append(r.members, n)
	}
	s.current = r
}

func (s *scutum) Submit(e *sim.Epoch, p sim.Payment) {
	r := s.current
	r.pending++
	primary := p.From % 2
	req := scutumSignedRequest{Request: scutumRequest{
		Payment: p, Supervisor: primary, SubmittedNS: int64(e.Now()),
	}}
	e.CPU(p.From, func() {
		req.PayerSig = e.Sign(p.From, req.Request)
	}, func() {
		if !sim.Send(e, p.From, primary, "scutum/payment-request", req, r.authorize) {
			r.reject(p, "request_queue")
		}
	})
}

func (s *scutum) Close(e *sim.Epoch) {
	s.current.closing = true
	s.current.maybeSeal()
}

func (r *scutumEpoch) reject(p sim.Payment, reason string) {
	if r.e.IsDone() {
		return
	}
	r.e.Reject(p, reason)
	r.pending--
	r.maybeSeal()
}

func (r *scutumEpoch) authorize(request scutumSignedRequest) {
	e := r.e
	p := request.Request.Payment
	primary := request.Request.Supervisor
	if e.IsDone() {
		return
	}
	if p.Epoch != e.ID || p.From < 0 || p.From >= len(r.reserved) ||
		p.To < 0 || p.To >= len(r.reserved) || p.From == p.To || p.Amount <= 0 ||
		primary != p.From%2 ||
		request.Request.SubmittedNS < int64(e.Start) || request.Request.SubmittedNS >= int64(e.End) {
		r.reject(p, "invalid_request")
		return
	}
	valid := false
	if !e.TryCPU(primary, func() {
		valid = e.Verify(p.From, request.Request, request.PayerSig)
	}, func() {
		if !valid {
			r.reject(p, "invalid_payer_signature")
			return
		}
		if r.replica[primary][p.From]-r.reserved[p.From] < p.Amount {
			r.reject(p, "insufficient_primary_balance")
			return
		}
		r.reserved[p.From] += p.Amount
		r.synchronize(scutumProposal{Transfer: request, Primary: primary, Backup: 1 - primary})
	}) {
		r.reject(p, "supervisor_cpu_queue")
	}
}

func (r *scutumEpoch) release(p sim.Payment, reason string) {
	r.reserved[p.From] -= p.Amount
	r.reject(p, reason)
}

func (r *scutumEpoch) synchronize(proposal scutumProposal) {
	e := r.e
	p := proposal.Transfer.Request.Payment
	sync := scutumSync{Proposal: proposal}
	e.CPU(proposal.Primary, func() {
		sync.Sig = e.Sign(proposal.Primary, proposal)
	}, func() {
		if !sim.Send(e, proposal.Primary, proposal.Backup, "scutum/sync", sync, r.backup) {
			r.release(p, "sync_queue")
		}
	})
}

func (r *scutumEpoch) backup(sync scutumSync) {
	e := r.e
	proposal := sync.Proposal
	p := proposal.Transfer.Request.Payment
	ack := scutumAck{Body: scutumAcknowledgement{Epoch: e.ID, ID: p.ID, By: proposal.Backup}}
	e.CPU(proposal.Backup, func() {
		if proposal.Primary != p.From%2 || proposal.Backup != 1-proposal.Primary ||
			!e.Verify(p.From, proposal.Transfer.Request, proposal.Transfer.PayerSig) ||
			!e.Verify(proposal.Primary, proposal, sync.Sig) {
			return
		}
		ack.Body.Hash = sim.Digest(sync)
		ack.Sig = e.Sign(proposal.Backup, ack.Body)
	}, func() {
		if len(ack.Sig) == 0 {
			r.release(p, "invalid_synchronization")
			return
		}
		if r.replica[proposal.Backup][p.From] < p.Amount {
			r.release(p, "insufficient_backup_balance")
			return
		}
		if !sim.Send(e, proposal.Backup, proposal.Primary, "scutum/sync-ack", ack, func(got scutumAck) {
			r.acknowledge(scutumRecord{Sync: sync, Ack: got})
		}) {
			r.release(p, "ack_queue")
			return
		}
		r.apply(proposal.Backup, scutumRecord{Sync: sync, Ack: ack})
	})
}

func (r *scutumEpoch) apply(supervisor int, record scutumRecord) {
	p := record.Sync.Proposal.Transfer.Request.Payment
	state := r.replica[supervisor]
	state[p.From] -= p.Amount
	state[p.To] += p.Amount
	r.records[supervisor] = append(r.records[supervisor], scutumEntry{payment: p, hash: sim.Digest(record)})
}

func (r *scutumEpoch) acknowledge(record scutumRecord) {
	e := r.e
	proposal := record.Sync.Proposal
	p := proposal.Transfer.Request.Payment
	valid := false
	e.CPU(proposal.Primary, func() {
		valid = record.Ack.Body.Epoch == e.ID && record.Ack.Body.ID == p.ID &&
			record.Ack.Body.By == proposal.Backup &&
			record.Ack.Body.Hash == sim.Digest(record.Sync) &&
			e.Verify(proposal.Backup, record.Ack.Body, record.Ack.Sig)
	}, func() {
		if !valid || r.replica[proposal.Primary][p.From] < p.Amount {
			e.Fail("scutum supervisor replicas disagreed on committed payment")
			return
		}
		r.reserved[p.From] -= p.Amount
		r.apply(proposal.Primary, record)
		e.Admit(p)
		r.payments = append(r.payments, p)
		r.notify(record)
		r.pending--
		r.maybeSeal()
	})
}

func (r *scutumEpoch) notify(record scutumRecord) {
	e := r.e
	proposal := record.Sync.Proposal
	p := proposal.Transfer.Request.Payment
	// Supervisors already have this record from synchronization. Other channel
	// members receive separate status messages, including the two endpoints
	// when they are ordinary members.
	status := scutumStatus{Payment: p, RecordHash: sim.Digest(record)}
	r.noticesPending += len(r.members)
	sent := sim.Broadcast(e, proposal.Primary, r.members, "scutum/payment-status", status, func(member int, got scutumStatus) {
		r.memberRecordCount[member]++
		if got.Payment.From == member {
			r.memberBalance[member] -= got.Payment.Amount
		}
		if got.Payment.To == member {
			r.memberBalance[member] += got.Payment.Amount
		}
		r.noticesPending--
		r.maybeSeal()
	})
	r.noticesPending -= len(r.members) - sent
	for _, endpoint := range []int{p.From, p.To} {
		receiver := endpoint
		r.noticesPending++
		ok := sim.Send(e, proposal.Primary, receiver, "scutum/endpoint-feedback", record, func(got scutumRecord) {
			valid := false
			e.CPU(receiver, func() {
				valid = got.Sync.Proposal.Transfer.Request.Payment == p &&
					e.Verify(proposal.Primary, got.Sync.Proposal, got.Sync.Sig) &&
					e.Verify(proposal.Backup, got.Ack.Body, got.Ack.Sig) &&
					got.Ack.Body.Hash == sim.Digest(got.Sync)
			}, func() {
				if valid && receiver == p.From {
					e.Receipt(p)
				} else if valid {
					e.Recipient(p)
				}
				r.noticesPending--
				r.maybeSeal()
			})
		})
		if !ok {
			r.noticesPending--
		}
	}
}

func scutumRoot(entries []scutumEntry) sim.Hash {
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].payment.ID < entries[j].payment.ID
	})
	hashes := make([]sim.Hash, len(entries))
	for i, entry := range entries {
		hashes[i] = entry.hash
	}
	return sim.Merkle(hashes)
}

func (r *scutumEpoch) maybeSeal() {
	e := r.e
	if !r.closing || r.sealing || r.pending != 0 || r.noticesPending != 0 || e.IsDone() {
		return
	}
	r.sealing = true
	proposal := scutumStateMessage{State: scutumState{
		Epoch: e.ID, Balances: append([]int64(nil), r.replica[0]...), RecordCount: len(r.records[0]),
	}}
	e.CPU(0, func() {
		proposal.State.RecordRoot = scutumRoot(r.records[0])
		proposal.SigA = e.Sign(0, proposal.State)
	}, func() {
		if !sim.Send(e, 0, 1, "scutum/state-sync", proposal, func(got scutumStateMessage) {
			r.certifyBackup(got)
		}) {
			e.Fail("scutum state sync queue full")
		}
	})
}

func (r *scutumEpoch) certifyBackup(message scutumStateMessage) {
	e := r.e
	e.CPU(1, func() {
		if e.Verify(0, message.State, message.SigA) &&
			scutumSameBalances(message.State.Balances, r.replica[1]) &&
			message.State.RecordCount == len(r.records[1]) &&
			message.State.RecordRoot == scutumRoot(r.records[1]) {
			message.SigB = e.Sign(1, message.State)
		}
	}, func() {
		if len(message.SigB) == 0 {
			e.Fail("scutum state reconciliation failed")
			return
		}
		if !sim.Send(e, 1, 0, "scutum/state-sync-ack", message.SigB, func(sig []byte) {
			message.SigB = sig
			valid := false
			e.CPU(0, func() {
				valid = e.Verify(1, message.State, sig)
			}, func() {
				if !valid {
					e.Fail("scutum invalid backup state signature")
					return
				}
				r.confirm(message)
			})
		}) {
			e.Fail("scutum state sync acknowledgement queue full")
		}
	})
}

func scutumSameBalances(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i, balance := range a {
		if b[i] != balance {
			return false
		}
	}
	return true
}

func (r *scutumEpoch) confirm(message scutumStateMessage) {
	e := r.e
	checkpoint := sim.Digest(message.State)
	if len(r.members) == 0 {
		r.finish(message.State)
		return
	}
	remaining := len(r.members)
	delivered := sim.Broadcast(e, 0, r.members, "scutum/state-update", message, func(member int, got scutumStateMessage) {
		vote := scutumStateVote{Epoch: e.ID, Member: member, Checkpoint: checkpoint}
		e.CPU(member, func() {
			if got.State.Epoch == e.ID && sim.Digest(got.State) == checkpoint &&
				len(got.State.Balances) == len(r.memberBalance) &&
				got.State.Balances[member] == r.memberBalance[member] &&
				got.State.RecordCount == r.memberRecordCount[member] &&
				e.Verify(0, got.State, got.SigA) && e.Verify(1, got.State, got.SigB) {
				vote.Signature = e.Sign(member, checkpoint)
			}
		}, func() {
			if len(vote.Signature) == 0 {
				e.Fail("scutum member could not verify epoch update")
				return
			}
			if !sim.Send(e, member, 0, "scutum/state-ack", vote, func(gotVote scutumStateVote) {
				valid := false
				e.CPU(0, func() {
					valid = gotVote.Member == member && gotVote.Epoch == e.ID &&
						gotVote.Checkpoint == checkpoint && e.Verify(member, gotVote.Checkpoint, gotVote.Signature)
				}, func() {
					if !valid {
						e.Fail("scutum invalid member state acknowledgement")
						return
					}
					remaining--
					if remaining == 0 {
						r.finish(message.State)
					}
				})
			}) {
				e.Fail("scutum state acknowledgement queue full")
			}
		})
	})
	if delivered != len(r.members) {
		e.Fail("scutum state broadcast queue full")
	}
}

func (r *scutumEpoch) finish(state scutumState) {
	e := r.e
	r.s.balances = state.Balances
	for _, p := range r.payments {
		e.Commit(p)
	}
	e.RecordBalances(r.s.balances)
	e.Done()
}
