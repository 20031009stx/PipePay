package protocols

import (
	"bytes"
	"math"
	"sort"

	"fairbenchmark/sim"
)

type pipeSubmission struct {
	batches     map[int]pipeBatch
	declaration *pipeSignedDeclaration
	records     []pipeRecord
}

func pipeSort(records []pipeRecord) {
	sort.Slice(records, func(i, j int) bool {
		a, b := records[i].Authorization, records[j].Authorization
		if a.Payment.From != b.Payment.From {
			return a.Payment.From < b.Payment.From
		}
		if a.Payment.ID != b.Payment.ID {
			return a.Payment.ID < b.Payment.ID
		}
		x, y := sim.Digest(a), sim.Digest(b)
		return bytes.Compare(x[:], y[:]) < 0
	})
}

func pipeRecordRoot(member int, records []pipeRecord) sim.Hash {
	leaves := make([]sim.Hash, len(records))
	for i, r := range records {
		leaves[i] = r.leaf(member)
	}
	return sim.Merkle(leaves)
}

// Identical retransmissions contribute once, including across early/final
// batches. A second tuple under the same key remains a distinct authorization.
func pipeSummarize(member, epoch int, input []pipeRecord) (pipeDeclaration, []pipeRecord, bool) {
	d := pipeDeclaration{Channel: pipeChannel, Epoch: epoch, Member: member}
	list := append([]pipeRecord(nil), input...)
	pipeSort(list)
	unique := list[:0]
	for _, r := range list {
		p := r.Authorization.Payment
		if p.Epoch != epoch || p.Amount <= 0 || p.From == p.To || (p.From != member && p.To != member) {
			return d, nil, false
		}
		if len(unique) > 0 && unique[len(unique)-1].Authorization == r.Authorization {
			prior := unique[len(unique)-1]
			if !bytes.Equal(prior.PayerSig, r.PayerSig) || !bytes.Equal(prior.PayeeSig, r.PayeeSig) {
				return d, nil, false
			}
			continue
		}
		if p.From == member {
			if d.OutAmount > math.MaxInt64-p.Amount {
				return d, nil, false
			}
			d.OutCount++
			d.OutAmount += p.Amount
		} else {
			if d.InAmount > math.MaxInt64-p.Amount {
				return d, nil, false
			}
			d.InCount++
			d.InAmount += p.Amount
		}
		unique = append(unique, r)
	}
	d.Root = pipeRecordRoot(member, unique)
	return d, unique, true
}

func (s *pipeEpoch) sendBatch(member int, final bool) {
	box := &s.boxes[member]
	records := append([]pipeRecord(nil), box.records[box.sent:]...)
	if len(records) == 0 {
		return
	}
	box.sent = len(box.records)
	index := len(box.batches) + 1
	box.batches = append(box.batches, pipeBatch{})
	e := s.e
	kind := "pipepay_pre_batch"
	if final {
		kind = "pipepay_final_batch"
	}
	s.outstanding++
	var batch pipeBatch
	e.CPU(member, func() {
		pipeSort(records)
		h := pipeBatchHeader{Channel: pipeChannel, Epoch: e.ID, Member: member, Index: index, Count: len(records), Root: pipeRecordRoot(member, records)}
		batch = pipeBatch{Header: h, Signature: e.Sign(member, h), Records: records}
	}, func() {
		box.batches[index-1] = batch
		s.deliverBatch(member, kind, batch)
	})
}

func (s *pipeEpoch) deliverBatch(member int, kind string, batch pipeBatch) {
	if !sim.Send(s.e, member, s.hub, kind, batch, func(wire pipeBatch) {
		s.receiveBatch(member, wire)
	}) {
		s.deliveryDone()
	}
}

func (s *pipeEpoch) verifyBatch(member int, batch pipeBatch) bool {
	e, h := s.e, batch.Header
	if h.Channel != pipeChannel || h.Epoch != e.ID || h.Member != member || h.Index <= 0 ||
		h.Count == 0 || h.Count != len(batch.Records) || !e.Verify(member, h, batch.Signature) ||
		pipeRecordRoot(member, batch.Records) != h.Root {
		return false
	}
	for _, r := range batch.Records {
		a := r.Authorization
		p := a.Payment
		if !pipeValidPayment(a, e.ID, e.Config.Nodes) || (p.From != member && p.To != member) ||
			len(r.PayerSig) != 64 || len(r.PayeeSig) != 64 {
			return false
		}
		// Cache only identical signed bytes. Both submissions still incur
		// network cost, membership checks and batch signature verification.
		key := r.leaf(p.From)
		if !s.checked[key] {
			if !e.Verify(p.From, a, r.PayerSig) || !e.Verify(p.To, a, r.PayeeSig) {
				return false
			}
			s.checked[key] = true
		}
	}
	return true
}

func (s *pipeEpoch) receiveBatch(member int, batch pipeBatch) {
	e := s.e
	var valid bool
	e.CPU(s.hub, func() {
		valid = s.verifyBatch(member, batch)
	}, func() {
		if !valid {
			e.Fail("PipePay challenge required: invalid submitted batch")
			return
		}
		sub := &s.received[member]
		if sub.batches == nil {
			sub.batches = make(map[int]pipeBatch)
		}
		index := batch.Header.Index
		if old, ok := sub.batches[index]; ok && old.Header != batch.Header {
			e.Fail("PipePay challenge required: conflicting batch headers")
			return
		}
		sub.batches[index] = batch
		for _, r := range batch.Records {
			p := r.Authorization.Payment
			if p.ID > uint64(len(s.trace[p.From])) {
				e.Fail("PipePay unknown sender-local payment")
				return
			}
			e.Admit(s.offer(p))
		}
		s.deliveryDone()
	})
}

func (s *pipeEpoch) declare(member int) {
	e, box := s.e, &s.boxes[member]
	s.outstanding++
	e.CPU(member, func() {
		body, records, ok := pipeSummarize(member, e.ID, box.records)
		if ok {
			box.records = records
			box.declaration = pipeSignedDeclaration{Body: body, Signature: e.Sign(member, body)}
		}
	}, func() {
		if len(box.declaration.Signature) == 0 {
			e.Fail("PipePay invalid local declaration")
			return
		}
		s.deliverDeclaration(member)
	})
}

func (s *pipeEpoch) deliverDeclaration(member int) {
	e := s.e
	if !sim.Send(e, member, s.hub, "pipepay_declaration", s.boxes[member].declaration, func(wire pipeSignedDeclaration) {
		var valid bool
		e.CPU(s.hub, func() {
			d := wire.Body
			valid = d.Channel == pipeChannel && d.Epoch == e.ID && d.Member == member &&
				e.Verify(member, d, wire.Signature)
		}, func() {
			sub := &s.received[member]
			if !valid || (sub.declaration != nil && sub.declaration.Body != wire.Body) {
				e.Fail("PipePay challenge required: invalid or conflicting final declaration")
				return
			}
			sub.declaration = &wire
			s.deliveryDone()
		})
	}) {
		s.deliveryDone()
	}
}

func (s *pipeEpoch) deliveryDone() {
	s.outstanding--
	s.tryFinalize()
}

type pipeMissing struct {
	Channel         sim.Hash
	Epoch, Member   int
	Have            []int
	NeedDeclaration bool
}

// Request the missing signed data once. Retransmit the original signatures;
// no node signs a replacement declaration after seeing others' records.
func (s *pipeEpoch) requestMissing(member int) {
	sub := s.received[member]
	req := pipeMissing{Channel: pipeChannel, Epoch: s.e.ID, Member: member, NeedDeclaration: sub.declaration == nil}
	for i := range sub.batches {
		req.Have = append(req.Have, i)
	}
	sort.Ints(req.Have)
	s.outstanding++
	if !sim.Send(s.e, s.hub, member, "pipepay_request_missing", req, func(wire pipeMissing) {
		if wire.Member != member || wire.Epoch != s.e.ID || wire.Channel != pipeChannel {
			s.e.Fail("PipePay invalid retransmission request")
			return
		}
		have := make(map[int]bool)
		for _, index := range wire.Have {
			have[index] = true
		}
		for _, batch := range s.boxes[member].batches {
			if !have[batch.Header.Index] {
				s.outstanding++
				s.deliverBatch(member, "pipepay_retransmit", batch)
			}
		}
		if wire.NeedDeclaration {
			s.outstanding++
			s.deliverDeclaration(member)
		}
		s.deliveryDone()
	}) {
		s.deliveryDone()
	}
}

func (s *pipeEpoch) reconcile() {
	e := s.e
	var missing []int
	var records []pipeRecord
	e.CPU(s.hub, func() {
		// Pair the exact copies, not just the net balance or transaction count.
		unpaired := make(map[sim.Hash]int)
		for i := range s.received {
			sub := &s.received[i]
			var all []pipeRecord
			for _, batch := range sub.batches {
				all = append(all, batch.Records...)
			}
			body, list, ok := pipeSummarize(i, e.ID, all)
			if !ok || sub.declaration == nil || sub.declaration.Body != body {
				missing = append(missing, i)
				continue
			}
			sub.records = list
			for _, r := range list {
				p := r.Authorization.Payment
				id := r.leaf(p.From)
				if _, exists := unpaired[id]; exists {
					delete(unpaired, id)
				} else {
					other := p.From
					if p.From == i {
						other = p.To
					}
					unpaired[id] = other
				}
				if p.From == i {
					records = append(records, r)
				}
			}
		}
		if len(missing) == 0 && len(unpaired) > 0 {
			want := make([]bool, len(s.received))
			for _, other := range unpaired {
				want[other] = true
			}
			for i, needed := range want {
				if needed {
					missing = append(missing, i)
				}
			}
		}
	}, func() {
		if len(missing) == 0 {
			s.propose(records)
			return
		}
		if s.retried {
			e.Fail("PipePay challenge required: unreconciled endpoint submissions")
			return
		}
		s.retried = true
		for _, member := range missing {
			s.requestMissing(member)
		}
		s.sealing = false
		s.tryFinalize()
	})
}
