package protocols

import (
	"testing"

	"fairbenchmark/sim"
)

// Bounds for the paper's 300-member, five-epoch, 5,000/s, 30 s case.
// These are envelope sizes for legal field widths, not measured extrema.
func TestPaperPipePayEnvelope(t *testing.T) {
	for _, tc := range []struct {
		p              sim.Payment
		request, reply int
	}{
		{sim.Payment{ID: 1, Epoch: 1, From: 1, To: 2, Amount: 1}, 223, 309},
		{sim.Payment{ID: 750000, Epoch: 5, From: 298, To: 299, Amount: 1}, 232, 318},
	} {
		record := pipeRecord{Authorization: pipeAuthorization{Channel: pipeChannel, Payment: tc.p}, PayerSig: make([]byte, 64)}
		if n := len(sim.Encode(record)); n != tc.request {
			t.Fatalf("request size %d, expected %d", n, tc.request)
		}
		record.PayeeSig = make([]byte, 64)
		if n := len(sim.Encode(record)); n != tc.reply {
			t.Fatalf("reply size %d, expected %d", n, tc.reply)
		}
	}
}
