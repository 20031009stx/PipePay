package protocols

import (
	"bytes"
	"sort"
	"time"

	"fairbenchmark/sim"
)

const pipeChannel = "pipepay-benchmark"

type pipeAuthorization struct {
	Channel string
	Payment sim.Payment
}

type pipeRecord struct {
	Authorization pipeAuthorization
	PayerSig      []byte
	PayeeSig      []byte
}

type pipeBatchHeader struct {
	Channel  string
	Epoch    int
	Receiver int
	Index    int
	Count    int
	Root     sim.Hash
}

type pipeBatch struct {
	Header    pipeBatchHeader
	Signature []byte
	Records   []pipeRecord
}

type pipeCheckpoint struct {
	Channel     string
	Epoch       int
	Hub         int
	Successor   int
	Predecessor sim.Hash
	Records     sim.Hash
	Balances    []int64
}

type pipeSignedCheckpoint struct {
	Header    pipeCheckpoint
	Signature []byte
}

type pipeOpening struct {
	balances   []int64
	checkpoint sim.Hash
}

type pipePaymentKey struct {
	sender int
	id     uint64
}

type pipeVerified struct {
	payment    sim.Payment
	digest     sim.Hash
	recordHash sim.Hash
}

type pipeInbox struct {
	records   []pipeRecord
	nextBatch int
	preDue    bool
}

type pipeEpoch struct {
	e              *sim.Epoch
	p              *pipePay
	hub            int
	inboxes        []pipeInbox
	verified       map[pipePaymentKey]pipeVerified
	checked        map[sim.Hash]bool
	opening        *pipeOpening
	bilateral      int
	batches        int
	closed         bool
	finalSubmitted bool
	sealing        bool
}

type pipeCheckpointDelivery struct {
	epoch      *pipeEpoch
	checkpoint pipeCheckpoint
	digest     sim.Hash
	committed  []sim.Payment
}

type pipeCheckpointView struct {
	height  int
	digest  sim.Hash
	pending map[int]pipeCheckpointDelivery
}

type pipePay struct {
	epochs   map[int]*pipeEpoch
	openings map[int]*pipeOpening
	views    []pipeCheckpointView
}

// NewPipePay models a healthy established channel with equal collateral and
// zero credit. Chain challenge and closing are outside its off-chain timer.
func NewPipePay() sim.Protocol {
	return &pipePay{
		epochs:   make(map[int]*pipeEpoch),
		openings: make(map[int]*pipeOpening),
	}
}

func (*pipePay) Name() string {
	return "PipePay"
}

func (p *pipePay) Start(e *sim.Epoch) {
	n := e.Config.Nodes
	if e.ID == 1 {
		balances := make([]int64, n)
		for node := range balances {
			balances[node] = e.Config.InitialBalance
		}
		genesis := sim.Digest(pipeCheckpoint{
			Channel: pipeChannel, Epoch: 0, Hub: -1, Successor: 0, Balances: balances,
		})
		p.openings[1] = &pipeOpening{balances: balances, checkpoint: genesis}
		p.views = make([]pipeCheckpointView, n)
		for node := range p.views {
			p.views[node] = pipeCheckpointView{
				digest: genesis, pending: make(map[int]pipeCheckpointDelivery),
			}
		}
	}

	s := &pipeEpoch{
		e:        e,
		p:        p,
		hub:      (e.ID - 1) % n,
		inboxes:  make([]pipeInbox, n),
		verified: make(map[pipePaymentKey]pipeVerified),
		checked:  make(map[sim.Hash]bool),
	}
	p.epochs[e.ID] = s
	if opening := p.openings[e.ID]; opening != nil {
		s.installOpening(opening)
		delete(p.openings, e.ID)
	}
	if e.Config.PreSettle {
		// The staggered local schedule is public when the window opens.
		for i := range s.inboxes {
			receiver := i
			at := e.Start + (e.End-e.Start)*time.Duration(i+1)/time.Duration(n+1)
			e.At(at, func() {
				if e.IsDone() || s.closed {
					return
				}
				s.inboxes[receiver].preDue = true
				if s.opening != nil {
					s.sendBatch(receiver, false)
				}
			})
		}
	}
}

func (p *pipePay) Submit(e *sim.Epoch, payment sim.Payment) {
	s := p.epochs[e.ID]
	if !pipeValidPayment(pipeAuthorization{Channel: pipeChannel, Payment: payment}, e.ID, e.Config.Nodes) {
		e.Reject(payment, "invalid_payment")
		return
	}
	s.bilateral++
	authorization := pipeAuthorization{Channel: pipeChannel, Payment: payment}
	var signature []byte
	if !e.TryCPU(payment.From, func() {
		signature = e.Sign(payment.From, authorization)
	}, func() {
		request := pipeRecord{Authorization: authorization, PayerSig: signature}
		if !sim.Send(e, payment.From, payment.To, "pipepay_payment", request, s.receiveRequest) {
			e.Reject(payment, "payment_link_queue")
			s.finishBilateral()
		}
	}) {
		e.Reject(payment, "sender_cpu_queue")
		s.finishBilateral()
	}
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
	return a.Channel == pipeChannel && p.Epoch == epoch &&
		p.From >= 0 && p.From < nodes && p.To >= 0 && p.To < nodes &&
		p.From != p.To && p.Amount > 0
}

func (s *pipeEpoch) receiveRequest(record pipeRecord) {
	e := s.e
	payment := record.Authorization.Payment
	var valid bool
	if !e.TryCPU(payment.To, func() {
		valid = pipeValidPayment(record.Authorization, e.ID, e.Config.Nodes) &&
			e.Verify(payment.From, record.Authorization, record.PayerSig)
		if valid {
			record.PayeeSig = e.Sign(payment.To, record.Authorization)
		}
	}, func() {
		if !valid {
			e.Reject(payment, "invalid_bilateral_authorization")
			s.finishBilateral()
			return
		}
		inbox := &s.inboxes[payment.To]
		inbox.records = append(inbox.records, record)
		e.Recipient(payment)
		// The receiver can submit the jointly authorized record even if the
		// sender's return message is delayed or dropped.
		sim.Send(e, payment.To, payment.From, "pipepay_receipt", record, func(reply pipeRecord) {
			var verified bool
			e.CPU(payment.From, func() {
				verified = reply.Authorization == record.Authorization &&
					e.Verify(payment.To, reply.Authorization, reply.PayeeSig)
			}, func() {
				if verified {
					e.Receipt(payment)
				}
			})
		})
		s.finishBilateral()
	}) {
		e.Reject(payment, "receiver_cpu_queue")
		s.finishBilateral()
	}
}

func (s *pipeEpoch) finishBilateral() {
	s.bilateral--
	s.tryFinalize()
}

func (s *pipeEpoch) installOpening(opening *pipeOpening) {
	s.opening = opening
	if !s.closed {
		for receiver, inbox := range s.inboxes {
			if inbox.preDue {
				s.sendBatch(receiver, false)
			}
		}
	}
	s.tryFinalize()
}

func pipeRecordRoot(records []pipeRecord) sim.Hash {
	leaves := make([]sim.Hash, len(records))
	for i, record := range records {
		leaves[i] = sim.Digest(record)
	}
	return sim.Merkle(leaves)
}

func (s *pipeEpoch) sendBatch(receiver int, final bool) {
	inbox := &s.inboxes[receiver]
	records := inbox.records
	if len(records) == 0 {
		return
	}
	inbox.records = nil
	inbox.preDue = false
	inbox.nextBatch++
	index := inbox.nextBatch
	s.batches++
	var batch pipeBatch
	e := s.e
	kind := "pipepay_pre_batch"
	if final {
		kind = "pipepay_final_batch"
	}
	e.CPU(receiver, func() {
		sort.SliceStable(records, func(i, j int) bool {
			a, b := records[i].Authorization.Payment, records[j].Authorization.Payment
			if a.From != b.From {
				return a.From < b.From
			}
			return a.ID < b.ID
		})
		header := pipeBatchHeader{
			Channel: pipeChannel, Epoch: e.ID, Receiver: receiver, Index: index,
			Count: len(records), Root: pipeRecordRoot(records),
		}
		batch = pipeBatch{Header: header, Signature: e.Sign(receiver, header), Records: records}
	}, func() {
		if !sim.Send(e, receiver, s.hub, kind, batch, func(delivery pipeBatch) {
			s.receiveBatch(receiver, delivery)
		}) {
			for _, record := range records {
				e.Reject(record.Authorization.Payment, "batch_link_queue")
			}
			s.finishBatch()
		}
	})
}

func (s *pipeEpoch) receiveBatch(receiver int, batch pipeBatch) {
	e := s.e
	var accepted []pipeVerified
	var rejected []sim.Payment
	e.CPU(s.hub, func() {
		header := batch.Header
		validBatch := header.Channel == pipeChannel && header.Epoch == e.ID &&
			header.Receiver == receiver && header.Index > 0 && header.Count == len(batch.Records) &&
			e.Verify(receiver, header, batch.Signature)
		leaves := make([]sim.Hash, len(batch.Records))
		if validBatch {
			for i, record := range batch.Records {
				leaves[i] = sim.Digest(record)
			}
			validBatch = sim.Merkle(leaves) == header.Root
		}
		for i, record := range batch.Records {
			authorization := record.Authorization
			payment := authorization.Payment
			if !validBatch || !pipeValidPayment(authorization, e.ID, e.Config.Nodes) || payment.To != receiver ||
				(!s.checked[leaves[i]] && (!e.Verify(payment.From, authorization, record.PayerSig) ||
					!e.Verify(payment.To, authorization, record.PayeeSig))) {
				rejected = append(rejected, payment)
				continue
			}
			accepted = append(accepted, pipeVerified{
				payment: payment, digest: sim.Digest(authorization), recordHash: leaves[i],
			})
		}
	}, func() {
		for _, payment := range rejected {
			e.Reject(payment, "invalid_batch_record")
		}
		for _, record := range accepted {
			payment := record.payment
			key := pipePaymentKey{sender: payment.From, id: payment.ID}
			prior, exists := s.verified[key]
			if !exists {
				e.Admit(payment)
			}
			if !exists || bytes.Compare(record.digest[:], prior.digest[:]) < 0 {
				s.verified[key] = record
			}
			s.checked[record.recordHash] = true
		}
		s.finishBatch()
	})
}

func (s *pipeEpoch) finishBatch() {
	s.batches--
	s.tryFinalize()
}

func (s *pipeEpoch) tryFinalize() {
	if s.e.IsDone() || !s.closed || s.opening == nil || s.bilateral != 0 {
		return
	}
	if !s.finalSubmitted {
		s.finalSubmitted = true
		for receiver := range s.inboxes {
			s.sendBatch(receiver, true)
		}
	}
	if s.batches == 0 && !s.sealing {
		s.sealing = true
		s.seal()
	}
}

func (s *pipeEpoch) seal() {
	e := s.e
	successor := (s.hub + 1) % e.Config.Nodes
	var committed, rejected []sim.Payment
	var signed pipeSignedCheckpoint
	e.CPU(s.hub, func() {
		records := make([]pipeVerified, 0, len(s.verified))
		for _, record := range s.verified {
			records = append(records, record)
		}
		sort.Slice(records, func(i, j int) bool {
			a, b := records[i].payment, records[j].payment
			if a.From != b.From {
				return a.From < b.From
			}
			return a.ID < b.ID
		})
		balances := append([]int64(nil), s.opening.balances...)
		blocked := make([]bool, len(balances))
		leaves := make([]sim.Hash, 0, len(records))
		for _, record := range records {
			payment := record.payment
			leaves = append(leaves, record.recordHash)
			if blocked[payment.From] || balances[payment.From] < payment.Amount {
				blocked[payment.From] = true
				rejected = append(rejected, payment)
				continue
			}
			balances[payment.From] -= payment.Amount
			balances[payment.To] += payment.Amount
			committed = append(committed, payment)
		}
		header := pipeCheckpoint{
			Channel: pipeChannel, Epoch: e.ID, Hub: s.hub, Successor: successor,
			Predecessor: s.opening.checkpoint, Records: sim.Merkle(leaves), Balances: balances,
		}
		signed = pipeSignedCheckpoint{Header: header, Signature: e.Sign(s.hub, header)}
	}, func() {
		for _, payment := range rejected {
			e.Reject(payment, "insufficient_balance")
		}
		if !sim.Send(e, s.hub, successor, "pipepay_handoff", signed, func(wire pipeSignedCheckpoint) {
			s.p.receiveCheckpoint(successor, s, wire, committed)
		}) {
			e.Fail("PipePay checkpoint handover was dropped")
			return
		}
		recipients := make([]int, 0, e.Config.Nodes-1)
		for node := 0; node < e.Config.Nodes; node++ {
			if node != successor {
				recipients = append(recipients, node)
			}
		}
		sim.Broadcast(e, s.hub, recipients, "pipepay_checkpoint_broadcast", signed, func(node int, wire pipeSignedCheckpoint) {
			s.p.receiveCheckpoint(node, s, wire, nil)
		})
	})
}

func (p *pipePay) receiveCheckpoint(node int, s *pipeEpoch, wire pipeSignedCheckpoint, committed []sim.Payment) {
	e := s.e
	checkpoint := wire.Header
	var digest sim.Hash
	var valid bool
	e.CPU(node, func() {
		valid = checkpoint.Channel == pipeChannel && checkpoint.Epoch == e.ID &&
			checkpoint.Hub == s.hub && checkpoint.Successor == (s.hub+1)%e.Config.Nodes &&
			len(checkpoint.Balances) == e.Config.Nodes &&
			e.Verify(checkpoint.Hub, checkpoint, wire.Signature)
		if valid {
			digest = sim.Digest(checkpoint)
		}
	}, func() {
		if !valid {
			if node == (s.hub+1)%e.Config.Nodes {
				e.Fail("PipePay successor could not verify checkpoint")
			}
			return
		}
		view := &p.views[node]
		if checkpoint.Epoch <= view.height {
			return
		}
		view.pending[checkpoint.Epoch] = pipeCheckpointDelivery{
			epoch: s, checkpoint: checkpoint, digest: digest, committed: committed,
		}
		p.applyCheckpoints(node)
	})
}

func (p *pipePay) applyCheckpoints(node int) {
	view := &p.views[node]
	for {
		delivery, exists := view.pending[view.height+1]
		if !exists {
			return
		}
		checkpoint := delivery.checkpoint
		if checkpoint.Predecessor != view.digest {
			if checkpoint.Successor == node {
				delivery.epoch.e.Fail("PipePay checkpoint does not extend the successor's predecessor")
			}
			return
		}
		delete(view.pending, checkpoint.Epoch)
		view.height = checkpoint.Epoch
		view.digest = delivery.digest
		if node != checkpoint.Successor {
			continue
		}
		e := delivery.epoch.e
		for _, payment := range delivery.committed {
			e.Commit(payment)
		}
		e.RecordBalances(checkpoint.Balances)
		if e.ID < e.Config.Epochs {
			opening := &pipeOpening{balances: checkpoint.Balances, checkpoint: delivery.digest}
			if next := p.epochs[e.ID+1]; next != nil {
				next.installOpening(opening)
			} else {
				p.openings[e.ID+1] = opening
			}
		}
		delete(p.epochs, e.ID)
		e.Done()
	}
}
