package protocols

import (
	"testing"
	"time"

	"fairbenchmark/sim"
)

func pipeConfig() sim.Config {
	return sim.Config{
		Nodes: 4, Epochs: 2, Total: 20, Window: time.Second, Seed: 42,
		Dist: "uniform", LinkMbps: 20, FullDuplex: true, LinkQueue: 2 * time.Second,
		MaxDrain: 10 * time.Second, CPUWorkers: 1, InitialBalance: 1000,
		Pipeline: true, PreSettle: true,
	}
}

func TestPipePayVerifiedHandoverAndPreSettlement(t *testing.T) {
	cfg := pipeConfig()
	result, err := sim.Run(cfg, NewPipePay())
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != "ok" || result.Committed != cfg.Total*cfg.Epochs || result.Receipted != result.Committed {
		t.Fatalf("status=%s failure=%s committed=%d receipts=%d", result.Status, result.Failure, result.Committed, result.Receipted)
	}
	if !result.Epochs[0].BalanceChecked || !result.Epochs[1].BalanceChecked {
		t.Fatal("handover must reconcile both epoch checkpoints")
	}
	if result.Epochs[1].StartNS != result.Epochs[0].OfferEndNS ||
		result.Epochs[1].StartNS >= result.Epochs[0].DoneNS {
		t.Fatal("second epoch must trade while the predecessor is settling")
	}
	if result.Network["pipepay_pre_batch"].Delivered == 0 ||
		result.Network["pipepay_final_batch"].Delivered == 0 {
		t.Fatalf("missing early or closing batches: %+v", result.Network)
	}
	// Member-to-self deliveries bypass links, including the hub's empty declaration.
	for _, kind := range []string{"pipepay_declaration", "pipepay_proposal", "pipepay_vote", "pipepay_certificate"} {
		if stat := result.Network[kind]; stat.Delivered != int64((cfg.Nodes-1)*cfg.Epochs) || stat.DeliveredBytes == 0 {
			t.Fatalf("%s must reach every remote member in each epoch: %+v", kind, stat)
		}
	}
}

func TestPipePayAblationAndInsufficientBalance(t *testing.T) {
	cfg := pipeConfig()
	cfg.Pipeline = false
	cfg.PreSettle = false
	cfg.InitialBalance = 0
	result, err := sim.Run(cfg, NewPipePay())
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != "ok" || result.Committed != 0 || result.Rejected != result.Offered {
		t.Fatalf("status=%s failure=%s committed=%d rejected=%d offered=%d",
			result.Status, result.Failure, result.Committed, result.Rejected, result.Offered)
	}
	if result.Epochs[1].StartNS != result.Epochs[0].DoneNS ||
		result.Network["pipepay_pre_batch"].Attempted != 0 {
		t.Fatal("ablations did not disable epoch overlap and early submission")
	}
}

func TestPipePayReservationsAcrossWindows(t *testing.T) {
	v := pipeView{balance: 10}
	first := pipeInbox{reservations: make(map[uint64]sim.Payment)}
	next := pipeInbox{reservations: make(map[uint64]sim.Payment)}
	p := sim.Payment{Epoch: 1, ID: 1, From: 0, To: 1, Amount: 7}
	if !v.reserve(&first, p, 0) || v.reserve(&first, p, 0) {
		t.Fatal("duplicate reservation")
	}
	p.Epoch, p.Amount = 2, 4
	if v.reserve(&next, p, 0) {
		t.Fatal("reserved funds were reused")
	}
	p.Amount = 3
	if !v.reserve(&next, p, 0) {
		t.Fatal("overlap should allow remaining funds")
	}
	if v.install(&first, 1, sim.Hash{}, 3) {
		t.Fatal("unsigned state released funds")
	}
	first.voted = true
	if !v.install(&first, 1, first.approved, 3) || v.reserved != 3 {
		t.Fatal("later reservation was lost")
	}
	bob := pipeView{}
	receipt := pipeInbox{voted: true, approved: sim.Hash{12}}
	box := pipeInbox{reservations: make(map[uint64]sim.Payment)}
	p.From, p.To, p.Amount = 1, 2, 10
	if bob.reserve(&box, p, 0) || bob.install(&receipt, 1, sim.Hash{}, 10) {
		t.Fatal("spent pending receipt")
	}
	if !bob.install(&receipt, 1, receipt.approved, 10) || !bob.reserve(&box, p, 0) {
		t.Fatal("certified credit unavailable")
	}
}

func pipeTestRecord(from, to int, id uint64, amount int64) pipeRecord {
	return pipeRecord{Authorization: pipeAuthorization{Channel: pipeChannel,
		Payment: sim.Payment{Epoch: 1, From: from, To: to, ID: id, Amount: amount}}}
}

func TestPipePayOrderingAndNoRecycling(t *testing.T) {
	records := []pipeRecord{
		pipeTestRecord(1, 2, 1, 10), pipeTestRecord(0, 2, 2, 10), pipeTestRecord(0, 1, 1, 10),
		pipeTestRecord(0, 2, 3, 1), pipeTestRecord(2, 1, 1, 2),
	}
	plan := pipeProcess([]int64{11, 0, 0}, []int64{0, 0, 2}, records)
	if len(plan.committed) != 2 || plan.balances[0] != 1 || plan.balances[1] != 12 || plan.balances[2] != -2 {
		t.Fatalf("incorrect blocked suffix, spending limit or pending credit: %+v", plan)
	}
	a, b := pipeTestRecord(0, 1, 1, 10), pipeTestRecord(0, 2, 1, 10)
	for _, order := range [][]pipeRecord{{a, b}, {b, a}} {
		plan = pipeProcess([]int64{25, 0, 0}, []int64{0, 0, 0}, order)
		da, db := sim.Digest(a.Authorization), sim.Digest(b.Authorization)
		winner := a
		if string(db[:]) < string(da[:]) {
			winner = b
		}
		if len(plan.committed) != 1 || plan.committed[0] != winner.Authorization.Payment {
			t.Fatal("conflicting key did not use the smallest digest")
		}
	}
}

func TestPipePayCompleteDeclarationAndProofs(t *testing.T) {
	a, b := pipeTestRecord(0, 1, 1, 5), pipeTestRecord(2, 0, 1, 4)
	d, records, ok := pipeSummarize(0, 1, []pipeRecord{b, a, b})
	if !ok || len(records) != 2 || d.OutCount != 1 || d.InCount != 1 || d.OutAmount != 5 || d.InAmount != 4 || d.Root != pipeRecordRoot(0, []pipeRecord{a, b}) {
		t.Fatal("final declaration lost or double-counted a payment")
	}
	if a.leaf(0) == a.leaf(1) {
		t.Fatal("direction was not bound")
	}
	for n := 1; n <= 9; n++ {
		leaves := make([]sim.Hash, n)
		for i := range leaves {
			leaves[i] = sim.Digest(i)
		}
		tree := pipeBuildTree(leaves)
		for mask := 1; mask < 1<<n; mask++ {
			var indices []int
			var known []sim.Hash
			for i, h := range leaves {
				if mask&(1<<i) != 0 {
					indices = append(indices, i)
					known = append(known, h)
				}
			}
			proof := tree.proof(indices)
			root, ok := pipeProve(n, indices, known, proof)
			if !ok || root != sim.Merkle(leaves) {
				t.Fatalf("n=%d mask=%d invalid proof", n, mask)
			}
			if _, ok = pipeProve(n, indices, known, append(proof, sim.Hash{})); ok {
				t.Fatal("trailing node")
			}
			if len(proof) > 0 {
				proof[0][0] ^= 1
				if root, ok = pipeProve(n, indices, known, proof); ok && root == tree.root() {
					t.Fatal("altered proof accepted")
				}
			}
		}
	}
}

type pipeObserver struct {
	*pipePay
	epoch *pipeEpoch
	prior pipeView
}

func (p *pipeObserver) Start(e *sim.Epoch) {
	p.pipePay.Start(e)
	p.epoch = p.epochs[e.ID]
	p.prior = p.views[0]
}

func TestPipePayBothEndpointsAndUnanimity(t *testing.T) {
	cfg := pipeConfig()
	cfg.Epochs = 1
	p := &pipeObserver{pipePay: NewPipePay().(*pipePay)}
	result, err := sim.Run(cfg, p)
	if err != nil || result.Status != "ok" {
		t.Fatalf("unexpected error %v %s", err, result.Failure)
	}
	s := p.epoch
	in, out := 0, 0
	for i, sub := range s.received {
		d := sub.declaration.Body
		if d.Member != i || d.Root != pipeRecordRoot(i, sub.records) || !s.boxes[i].voted || p.views[i].reserved != 0 {
			t.Fatal("missing declaration, vote or stale reservation")
		}
		in += d.InCount
		out += d.OutCount
	}
	if in != cfg.Total || out != cfg.Total || s.received[s.hub].declaration.Body.InCount != 0 {
		t.Fatalf("expected two submissions per payment plus an empty hub declaration, in=%d out=%d", in, out)
	}
	p.views[0] = p.prior
	cert := pipeCertificate{State: *s.candidate, Votes: append([][]byte(nil), s.votes...)}
	if !s.verifyCertificate(0, cert) {
		t.Fatal("valid certificate rejected")
	}
	cert.Votes[0] = s.e.Sign(0, pipeProposal{sim.Digest(cert.State)})
	if s.verifyCertificate(0, cert) {
		t.Fatal("proposal counted as a vote")
	}
	cert.Votes[0] = s.votes[1]
	if s.verifyCertificate(0, cert) {
		t.Fatal("duplicate signer counted")
	}
	cert.Votes = s.votes[1:]
	if s.verifyCertificate(0, cert) {
		t.Fatal("incomplete certificate")
	}
	cert.Votes = s.votes
	cert.State.Predecessor[0] ^= 1
	if s.verifyCertificate(0, cert) {
		t.Fatal("wrong predecessor")
	}
}

func TestPipePayCloseOverlapWithMultipleWorkers(t *testing.T) {
	cfg := pipeConfig()
	cfg.Epochs, cfg.CPUWorkers, cfg.Window = 5, 3, 10*time.Millisecond
	cfg.InitialBalance = 2
	result, err := sim.Run(cfg, NewPipePay())
	if err != nil || result.Status != "ok" || result.Rejected == 0 || result.Committed == 0 || result.Unresolved != 0 {
		t.Fatalf("overlapping epochs failed: %v %s, counts %d %d", err, result.Failure, result.Committed, result.Rejected)
	}
}

// Drop an already delivered early batch from the leader's inbox, leaving
// the signed declaration unchanged. The second case also removes the
// retained copy, so the leader must not certify the incomplete record set.
type missingPipeBatch struct {
	*pipePay
	persistent bool
	lost       bool
}

func (p *missingPipeBatch) Start(e *sim.Epoch) {
	p.pipePay.Start(e)
	s := p.epochs[e.ID]
	e.At(e.End-time.Millisecond, func() {
		for member, sub := range s.received {
			if len(sub.batches) == 0 {
				continue
			}
			delete(sub.batches, 1)
			if p.persistent {
				s.boxes[member].batches = nil
			}
			p.lost = true
			return
		}
	})
}

func TestPipePayMissingCopy(t *testing.T) {
	cfg := pipeConfig()
	cfg.Epochs = 1
	cfg.Window = 3 * time.Second
	for _, permanent := range []bool{false, true} {
		p := &missingPipeBatch{pipePay: NewPipePay().(*pipePay), persistent: permanent}
		result, err := sim.Run(cfg, p)
		if err != nil || !p.lost || result.Network["pipepay_request_missing"].Delivered != 1 {
			t.Fatalf("missing-copy request not delivered: %v %+v", err, result.Network)
		}
		if permanent {
			if result.Status != "failed" || result.Committed != 0 || result.Network["pipepay_vote"].Attempted != 0 {
				t.Fatal("certified a persistent discrepancy")
			}
		} else if result.Status != "ok" || result.Committed != cfg.Total || result.Network["pipepay_retransmit"].Delivered != 1 {
			t.Fatal("retransmission did not restore both copies")
		}
	}
}
