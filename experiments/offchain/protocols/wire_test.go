package protocols

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"fairbenchmark/sim"
)

// The revised transport uses a 32-byte channel ID and sender-local IDs.
// These are envelope sizes for legal field widths, not measured extrema.
func TestPipePayEnvelope(t *testing.T) {
	for _, tc := range []struct {
		p              sim.Payment
		request, reply int
	}{
		{sim.Payment{ID: 1, Epoch: 1, From: 1, To: 2, Amount: 1}, 250, 336},
		{sim.Payment{ID: 150000, Epoch: 5, From: 298, To: 299, Amount: 1}, 259, 345},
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

// Literal field widths follow abi.encodePacked in PipePayChannel.sol.
// Signed balance array elements are sign-extended to a whole ABI word.
func TestPipePayContractEncoding(t *testing.T) {
	var channel, prev, config, declarations, decisions sim.Hash
	for i := range channel {
		channel[i], prev[i], config[i], declarations[i], decisions[i] = 0x11, 0x22, 0x33, 0x44, 0x55
	}
	assertPacked := func(name string, actual []byte, expected string) {
		t.Helper()
		if got := hex.EncodeToString(actual); got != expected {
			t.Fatalf("%s encoding %s, want %s", name, got, expected)
		}
	}
	cid := strings.Repeat("11", 32)
	root := strings.Repeat("44", 32)
	amount := "0000000000000000000000000000000a"
	payment := pipeAuthorization{Channel: channel, Payment: sim.Payment{Epoch: 2, From: 3, ID: 4, To: 5, Amount: 10}}
	assertPacked("payment", payment.CanonicalBytes(), "01"+cid+"0000000000000002"+"00000003"+"0000000000000004"+"00000005"+amount)
	batch := pipeBatchHeader{Channel: channel, Epoch: 2, Member: 3, Index: 4, Count: 5, Root: declarations}
	assertPacked("batch", batch.CanonicalBytes(), "02"+cid+"0000000000000002"+"00000003"+"00000004"+"00000005"+root)
	d := pipeDeclaration{Channel: channel, Epoch: 2, Member: 3, OutCount: 4, InCount: 5, OutAmount: 10, InAmount: 11, Root: declarations}
	assertPacked("declaration", d.CanonicalBytes(), "03"+cid+"0000000000000002"+"00000003"+"00000004"+"00000005"+amount+"0000000000000000000000000000000b"+root)
	cp := pipeCheckpoint{Channel: channel, Epoch: 2, Predecessor: prev, Config: config, Declarations: declarations, Decisions: decisions, Balances: []int64{-2, 12}}
	words, err := hex.DecodeString(strings.Repeat("ff", 31) + "fe" + strings.Repeat("00", 31) + "0c")
	if err != nil {
		t.Fatal(err)
	}
	bh := sha256.Sum256(words)
	assertPacked("checkpoint", cp.CanonicalBytes(), "06"+cid+"0000000000000002"+strings.Repeat("22", 32)+strings.Repeat("33", 32)+root+strings.Repeat("55", 32)+hex.EncodeToString(bh[:]))
	digest := sim.Digest(cp)
	assertPacked("proposal", pipeProposal{digest}.CanonicalBytes(), "07"+hex.EncodeToString(digest[:]))
	assertPacked("vote", pipeVote{digest}.CanonicalBytes(), "08"+hex.EncodeToString(digest[:]))
}
