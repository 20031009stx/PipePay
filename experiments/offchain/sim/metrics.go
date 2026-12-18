package sim

import (
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"time"
)

type EpochStats struct {
	Epoch           int                `json:"epoch"`
	StartNS         int64              `json:"start_ns"`
	OfferEndNS      int64              `json:"offer_end_ns"`
	DoneNS          int64              `json:"done_ns"`
	EpochTPS        float64            `json:"epoch_tps"`
	CutoffAdmitted  int                `json:"cutoff_admitted"`
	CutoffReceipted int                `json:"cutoff_receipted"`
	CutoffRejected  int                `json:"cutoff_rejected"`
	Planned         int                `json:"planned"`
	Offered         int                `json:"offered"`
	Admitted        int                `json:"admitted"`
	Receipted       int                `json:"receipted"`
	RecipientProof  int                `json:"recipient_proof"`
	Committed       int                `json:"committed"`
	Rejected        int                `json:"rejected"`
	Unresolved      int                `json:"unresolved"`
	RejectReasons   map[string]int     `json:"reject_reasons"`
	Signatures      int                `json:"signatures"`
	Verifications   int                `json:"verifications"`
	CPUWorkNS       int64              `json:"cpu_work_ns"`
	Network         map[string]Traffic `json:"network"`
	BalanceChecked  bool               `json:"balance_checked"`
	TraceSHA256     string             `json:"trace_sha256"`
}

type Latency struct {
	Samples int     `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
}

type RunResult struct {
	Scheme             string             `json:"scheme"`
	Config             Config             `json:"config"`
	Status             string             `json:"status"`
	Failure            string             `json:"failure,omitempty"`
	TraceSHA256        string             `json:"trace_sha256"`
	Committed          int                `json:"committed"`
	Planned            int                `json:"planned"`
	Offered            int                `json:"offered"`
	Admitted           int                `json:"admitted"`
	Receipted          int                `json:"receipted"`
	RecipientProof     int                `json:"recipient_proof"`
	Rejected           int                `json:"rejected"`
	Unresolved         int                `json:"unresolved"`
	VirtualSeconds     float64            `json:"virtual_seconds"`
	LastDeliverySecond float64            `json:"last_delivery_second"`
	TPS                float64            `json:"tps"`
	MeanEpochTPS       float64            `json:"mean_epoch_tps"`
	ReceiptLatency     Latency            `json:"receipt_latency"`
	RecipientLatency   Latency            `json:"recipient_latency"`
	CommitLatency      Latency            `json:"commit_latency"`
	Network            map[string]Traffic `json:"network"`
	Epochs             []EpochStats       `json:"epochs"`
}

const (
	offeredFlag uint8 = 1 << iota
	admittedFlag
	receiptFlag
	recipientFlag
	commitFlag
	rejectFlag
)

func (e *Epoch) index(p Payment) (int, bool) {
	first := uint64(e.ID-1)*uint64(e.Config.Total) + 1
	if p.Epoch != e.ID || p.ID < first || p.ID-first >= uint64(e.Config.Total) ||
		p.From < 0 || p.From >= e.Config.Nodes || p.To < 0 || p.To >= e.Config.Nodes ||
		p.From == p.To || p.Amount != 1 {
		e.Fail("invalid payment identity reported to the benchmark")
		return 0, false
	}
	i := int(p.ID - first)
	if e.flags[i]&offeredFlag == 0 {
		e.Fail("reported payment was not offered")
		return 0, false
	}
	return i, true
}

func (e *Epoch) Admit(p Payment) {
	if i, ok := e.index(p); ok && e.flags[i]&(admittedFlag|rejectFlag) == 0 {
		e.flags[i] |= admittedFlag
		e.stats.Admitted++
	}
}

func (e *Epoch) Receipt(p Payment) {
	if i, ok := e.index(p); ok && e.flags[i]&(receiptFlag|rejectFlag) == 0 {
		e.flags[i] |= receiptFlag
		e.stats.Receipted++
		e.engine.receiptTimes.observe(e.Now() - e.offerTime[i])
	}
}

// Recipient records delivery of a verifiable authorization or receipt to the payee.
func (e *Epoch) Recipient(p Payment) {
	if i, ok := e.index(p); ok && e.flags[i]&(recipientFlag|rejectFlag) == 0 {
		e.flags[i] |= recipientFlag
		e.stats.RecipientProof++
		e.engine.recipientTimes.observe(e.Now() - e.offerTime[i])
	}
}

func (e *Epoch) Commit(p Payment) {
	i, ok := e.index(p)
	if !ok {
		return
	}
	if e.done || e.flags[i]&(commitFlag|rejectFlag) != 0 {
		e.Fail("late, duplicate, or rejected payment reported as committed")
		return
	}
	e.flags[i] |= commitFlag
	e.stats.Committed++
	e.engine.balances[p.From] -= p.Amount
	e.engine.balances[p.To] += p.Amount
	e.engine.commitTimes.observe(e.Now() - e.offerTime[i])
}

func (e *Epoch) Reject(p Payment, reason string) {
	if i, ok := e.index(p); ok && e.flags[i]&(commitFlag|rejectFlag) == 0 {
		e.flags[i] |= rejectFlag
		e.stats.Rejected++
		e.stats.RejectReasons[reason]++
	}
}

// RecordBalances reconciles the protocol's certified account vector with
// independent benchmark accounting over unique commits.
func (e *Epoch) RecordBalances(balances []int64) {
	if len(balances) != len(e.engine.balances) {
		e.Fail("checkpoint balance vector has the wrong length")
		return
	}
	for i, balance := range balances {
		if balance != e.engine.balances[i] || balance < 0 {
			e.Fail("checkpoint balances disagree with committed payments")
			return
		}
	}
	e.stats.BalanceChecked = true
}

type histogram map[int64]int

func (h histogram) observe(d time.Duration) {
	width := time.Millisecond
	if d > 10*time.Second {
		width = 10 * time.Millisecond
	}
	value := int64(((d + width - 1) / width * width) / time.Millisecond)
	h[value]++
}

func (h histogram) summarize() Latency {
	var result Latency
	keys := make([]int64, 0, len(h))
	for key, n := range h {
		keys = append(keys, key)
		result.Samples += n
	}
	if result.Samples == 0 {
		return result
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	thresholds := []int{50, 95, 99}
	points := []*float64{&result.P50MS, &result.P95MS, &result.P99MS}
	seen, next := 0, 0
	for _, key := range keys {
		seen += h[key]
		for next < len(points) && seen*100 >= result.Samples*thresholds[next] {
			*points[next] = float64(key)
			next++
		}
	}
	return result
}

func (r *engine) result() RunResult {
	result := RunResult{
		Scheme: r.protocol.Name(), Config: r.config, Status: "ok", Failure: r.failure,
		Planned: r.config.Total * r.config.Epochs, VirtualSeconds: r.lastDone.Seconds(),
		LastDeliverySecond: r.lastDelivery.Seconds(), Network: make(map[string]Traffic),
		ReceiptLatency: r.receiptTimes.summarize(), RecipientLatency: r.recipientTimes.summarize(), CommitLatency: r.commitTimes.summarize(),
	}
	trace := sha256.New()
	for _, e := range r.epochs {
		row := &e.stats
		digest := e.trace.Sum(nil)
		row.TraceSHA256 = hex.EncodeToString(digest)
		trace.Write(digest)
		if e.done {
			row.EpochTPS = float64(row.Committed) / (time.Duration(row.DoneNS - row.StartNS)).Seconds()
			result.MeanEpochTPS += row.EpochTPS
		}
		row.Unresolved = row.Offered - row.Committed - row.Rejected
		result.Offered += row.Offered
		result.Admitted += row.Admitted
		result.Receipted += row.Receipted
		result.RecipientProof += row.RecipientProof
		result.Committed += row.Committed
		result.Rejected += row.Rejected
		result.Unresolved += row.Unresolved
		for kind, stat := range row.Network {
			total := result.Network[kind]
			total.Attempted += stat.Attempted
			total.Delivered += stat.Delivered
			total.Dropped += stat.Dropped
			total.AttemptedBytes += stat.AttemptedBytes
			total.DeliveredBytes += stat.DeliveredBytes
			if stat.MaxWait > total.MaxWait {
				total.MaxWait = stat.MaxWait
			}
			result.Network[kind] = total
		}
		result.Epochs = append(result.Epochs, *row)
	}
	result.TraceSHA256 = hex.EncodeToString(trace.Sum(nil))
	if r.failure != "" {
		result.Status = "failed"
		result.MeanEpochTPS = 0
		return result
	}
	result.MeanEpochTPS /= float64(r.config.Epochs)
	if result.VirtualSeconds > 0 {
		result.TPS = float64(result.Committed) / result.VirtualSeconds
	}
	return result
}
