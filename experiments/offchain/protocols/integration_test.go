package protocols

import (
	"testing"
	"time"

	"fairbenchmark/sim"
)

func TestHealthyProtocolsCommitAcrossEpochs(t *testing.T) {
	for _, protocol := range []sim.Protocol{NewPipePay(), NewGarou(), NewScutumPay(), NewHyperPay()} {
		t.Run(protocol.Name(), func(t *testing.T) {
			cfg := sim.Config{
				Nodes: 6, Epochs: 2, Total: 24, Window: time.Second, Seed: 37,
				Dist: "uniform", LinkMbps: 20, FullDuplex: true, LinkQueue: 2 * time.Second,
				MaxDrain: time.Minute, CPUWorkers: 1, InitialBalance: 49,
				Pipeline: true, PreSettle: true,
			}
			result, err := sim.Run(cfg, protocol)
			if err != nil {
				t.Fatal(err)
			}
			if result.Status != "ok" || result.Committed != 48 || result.Offered != 48 ||
				result.Receipted != 48 || result.RecipientProof != 48 || len(result.Epochs) != 2 {
				t.Fatalf("inconsistent run: %s %s, committed=%d, offered=%d, payer=%d, payee=%d",
					result.Status, result.Failure, result.Committed, result.Offered, result.Receipted, result.RecipientProof)
			}
			for _, epoch := range result.Epochs {
				if !epoch.BalanceChecked || epoch.Signatures == 0 || epoch.Verifications == 0 {
					t.Fatalf("missing checkpoint or cryptographic accounting: %+v", epoch)
				}
			}
		})
	}
}
