package protocols

import (
	"math"
	"time"

	"fairbenchmark/sim"
)

// A view belongs to one member. Only certificate delivery to that member
// changes its spendable balance. Reservations span all overlapping windows.
type pipeView struct {
	height            int
	state             sim.Hash
	balance, reserved int64
}

type pipeInbox struct {
	records      []pipeRecord
	sent         int
	batches      []pipeBatch
	preDue       bool
	reservations map[uint64]sim.Payment
	reserved     int64
	declaration  pipeSignedDeclaration
	voted        bool
	approved     sim.Hash
}

func (v *pipeView) reserve(box *pipeInbox, payment sim.Payment, credit int64) bool {
	if payment.Amount <= 0 || payment.Amount > v.balance+credit-v.reserved {
		return false
	}
	if _, used := box.reservations[payment.ID]; used {
		return false
	}
	box.reservations[payment.ID] = payment
	box.reserved += payment.Amount
	v.reserved += payment.Amount
	return true
}

func (v *pipeView) install(box *pipeInbox, epoch int, digest sim.Hash, balance int64) bool {
	if !box.voted || box.approved != digest || v.height+1 != epoch || box.reserved > v.reserved {
		return false
	}
	v.height, v.state, v.balance = epoch, digest, balance
	v.reserved -= box.reserved
	box.reserved = 0
	box.reservations = nil
	return true
}

type pipePay struct {
	epochs  map[int]*pipeEpoch
	views   []pipeView
	credits []int64
	config  sim.Hash
	total   int64
	opening pipeCheckpoint
}

type pipeEpoch struct {
	voteDigest     sim.Hash
	e              *sim.Epoch
	p              *pipePay
	hub, successor int
	boxes          []pipeInbox
	received       []pipeSubmission
	checked        map[sim.Hash]bool
	// These IDs correlate metrics only. Protocol keys are sender-local.
	trace                                           [][]uint64
	bilateral, outstanding                          int
	closed, ready, finalSubmitted, sealing, retried bool
	votes                                           [][]byte
	numVotes, installed                             int
	candidate                                       *pipeCheckpoint
	committed                                       []sim.Payment
}

// NewPipePay benchmarks equal collateral, zero credit and honest members.
// A dispute stops the off-chain run; chain replay is not charged as a commit.
func NewPipePay() sim.Protocol { return &pipePay{epochs: make(map[int]*pipeEpoch)} }
func (*pipePay) Name() string  { return "PipePay" }

func (p *pipePay) Start(e *sim.Epoch) {
	n := e.Config.Nodes
	if e.ID == 1 {
		if e.Config.InitialBalance > math.MaxInt64/int64(n) || uint64(e.Config.Total) > math.MaxUint32 || uint64(n) > math.MaxUint32 {
			e.Fail("PipePay configuration exceeds the benchmark integer range")
			return
		}
		p.total = e.Config.InitialBalance * int64(n)
		p.credits = make([]int64, n)
		p.config = pipeConfigDigest(e, p.credits)
		genesis := pipeCheckpoint{Channel: pipeChannel, Config: p.config, Balances: make([]int64, n)}
		for i := range genesis.Balances {
			genesis.Balances[i] = e.Config.InitialBalance
		}
		p.opening = genesis
		initial := sim.Digest(genesis)
		p.views = make([]pipeView, n)
		for i := range p.views {
			p.views[i] = pipeView{state: initial, balance: e.Config.InitialBalance}
		}
	}
	s := &pipeEpoch{e: e, p: p, hub: (e.ID - 1) % n, successor: e.ID % n,
		boxes: make([]pipeInbox, n), received: make([]pipeSubmission, n),
		checked: make(map[sim.Hash]bool), trace: make([][]uint64, n), votes: make([][]byte, n)}
	p.epochs[e.ID] = s
	// Consecutive proposals require verified predecessors. Trading itself
	// may start while a previous epoch still has outstanding votes.
	s.ready = p.opening.Epoch == e.ID-1
	for i := range s.boxes {
		s.boxes[i].reservations = make(map[uint64]sim.Payment)
		if e.Config.PreSettle {
			member := i
			at := e.Start + (e.End-e.Start)*time.Duration(i+1)/time.Duration(n+1)
			e.At(at, func() {
				if !s.closed {
					s.boxes[member].preDue = true
					if s.ready {
						s.sendBatch(member, false)
					}
				}
			})
		}
	}
}

func (s *pipeEpoch) openSettlement() {
	s.ready = true
	if !s.closed {
		for i := range s.boxes {
			if s.boxes[i].preDue {
				s.sendBatch(i, false)
			}
		}
	}
	s.tryFinalize()
}

func (p *pipePay) Close(e *sim.Epoch) {
	s := p.epochs[e.ID]
	s.closed = true
	if e.Config.Pipeline {
		e.StartNext()
	}
	s.tryFinalize()
}

func pipeValidPayment(a pipeAuthorization, epoch, nodes int) bool {
	p := a.Payment
	return a.Channel == pipeChannel && p.Epoch == epoch && p.ID > 0 && p.Amount > 0 &&
		p.From >= 0 && p.From < nodes && p.To >= 0 && p.To < nodes && p.From != p.To
}

// Keep the shared workload untouched. A sender assigns the next number in
// its own epoch. Only the metrics layer uses the global offer identifier.
func (s *pipeEpoch) offer(p sim.Payment) sim.Payment {
	p.ID = s.trace[p.From][p.ID-1]
	return p
}

func (p *pipePay) Submit(e *sim.Epoch, offer sim.Payment) {
	s := p.epochs[e.ID]
	a := pipeAuthorization{Channel: pipeChannel, Payment: offer}
	if !pipeValidPayment(a, e.ID, e.Config.Nodes) {
		e.Reject(offer, "invalid_payment")
		return
	}
	from := offer.From
	s.trace[from] = append(s.trace[from], offer.ID)
	a.Payment.ID = uint64(len(s.trace[from]))
	s.bilateral++
	var sig []byte
	if !e.TryCPU(from, func() {
		// Worker callbacks run serially on the event loop. The check and
		// reservation are one operation before any signature is released.
		if p.views[from].reserve(&s.boxes[from], a.Payment, p.credits[from]) {
			sig = e.Sign(from, a)
		}
	}, func() {
		if sig == nil {
			e.Reject(offer, "insufficient_available_balance")
			s.finishBilateral()
			return
		}
		request := pipeRecord{Authorization: a, PayerSig: sig}
		if !sim.Send(e, from, offer.To, "pipepay_payment", request, s.receiveRequest) {
			// An unanswered authorization stays reserved until this epoch
			// is resolved. Any later windows see the outstanding debit.
			e.Reject(offer, "payment_link_queue")
			s.finishBilateral()
		}
	}) {
		e.Reject(offer, "sender_cpu_queue")
		s.finishBilateral()
	}
}

func (s *pipeEpoch) receiveRequest(record pipeRecord) {
	e := s.e
	a := record.Authorization
	p := a.Payment
	if !pipeValidPayment(a, e.ID, e.Config.Nodes) || p.ID > uint64(len(s.trace[p.From])) {
		e.Fail("PipePay malformed payment request")
		return
	}
	offer := s.offer(p)
	if !e.TryCPU(p.To, func() {
		if e.Verify(p.From, a, record.PayerSig) {
			record.PayeeSig = e.Sign(p.To, a)
		}
	}, func() {
		if len(record.PayeeSig) == 0 {
			e.Reject(offer, "invalid_bilateral_authorization")
			s.finishBilateral()
			return
		}
		s.boxes[p.To].records = append(s.boxes[p.To].records, record)
		e.Recipient(offer)
		if !sim.Send(e, p.To, p.From, "pipepay_receipt", record, func(reply pipeRecord) {
			var ok bool
			e.CPU(p.From, func() {
				ok = reply.Authorization == a && e.Verify(p.To, a, reply.PayeeSig)
			}, func() {
				if !ok {
					e.Fail("PipePay challenge required: invalid countersignature")
					return
				}
				s.boxes[p.From].records = append(s.boxes[p.From].records, reply)
				e.Receipt(offer)
				s.finishBilateral()
			})
		}) {
			e.Fail("PipePay challenge required: missing countersigned receipt")
		}
	}) {
		e.Reject(offer, "receiver_cpu_queue")
		s.finishBilateral()
	}
}

func (s *pipeEpoch) finishBilateral() {
	s.bilateral--
	s.tryFinalize()
}

func (s *pipeEpoch) tryFinalize() {
	if !s.closed || !s.ready || s.bilateral != 0 || s.sealing {
		return
	}
	if !s.finalSubmitted {
		s.finalSubmitted = true
		for i := range s.boxes {
			s.sendBatch(i, true)
			s.declare(i)
		}
	}
	// The successor may collect batches as soon as it installs the
	// preceding certificate. A new proposal also requires every voter
	// to have the certified predecessor in its own view.
	if s.outstanding == 0 && s.p.epochs[s.e.ID-1] == nil {
		s.sealing = true
		s.reconcile()
	}
}
