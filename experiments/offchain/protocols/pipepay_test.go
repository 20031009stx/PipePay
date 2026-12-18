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
		result.Network["pipepay_final_batch"].Delivered == 0 ||
		result.Network["pipepay_handoff"].Delivered != 2 {
		t.Fatalf("missing settlement or handover: %+v", result.Network)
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
