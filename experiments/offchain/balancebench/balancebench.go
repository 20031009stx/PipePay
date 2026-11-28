package balancebench

import (
	"container/heap"
	"encoding/csv"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
)

type Config struct {
	Schemes           []string
	NumNode           int
	OfferedTPS        int
	DurationSeconds   int
	SampleStepSeconds int
	EpochSeconds      int
	InitialBalance    int
	RechargeAmount    int
	RechargeAtSeconds float64
	SaturationWindowS int
	AmountMin         int
	AmountMax         int
	Dist              string
	Seed              int64
	CreditReceiver    bool
}

type Sample struct {
	Scheme             string
	TimeSeconds        float64
	CumulativeFinished int
	BalanceSum         int
	ActiveNodes        int
	Generated          int
	Accepted           int
	Invalid            int
	Recharged          bool
}

type EventSummary struct {
	Scheme                   string
	RechargeTimeSeconds      float64
	CumulativeBeforeRecharge int
	CumulativeFinal          int
	Generated                int
	Accepted                 int
	Invalid                  int
	InitialBalance           int
	RechargeAmount           int
	AmountMin                int
	AmountMax                int
	CreditReceiver           bool
}

type RunOutput struct {
	Samples []Sample
	Events  []EventSummary
}

const (
	evAccept = iota
	evComplete
	evCredit
	evPreSettle // Concurrency 专用：节点预结算
	evEpochEnd  // Concurrency 专用：epoch 统一结算
)

type event struct {
	atMs     int
	kind     int
	sender   int
	receiver int
	amount   int
	idx      int
}

type eventPQ []*event

func (pq eventPQ) Len() int           { return len(pq) }
func (pq eventPQ) Less(i, j int) bool { return pq[i].atMs < pq[j].atMs }
func (pq eventPQ) Swap(i, j int)      { pq[i], pq[j] = pq[j], pq[i]; pq[i].idx = i; pq[j].idx = j }
func (pq *eventPQ) Push(x any)        { item := x.(*event); item.idx = len(*pq); *pq = append(*pq, item) }
func (pq *eventPQ) Pop() any {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*pq = old[:n-1]
	return item
}

func NormalizeScheme(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "con", "concurrency":
		return "Concurrency"
	case "payhub", "garou":
		return "PayHub"
	case "hyperpay":
		return "HyperPay"
	case "scutum", "scutumpay":
		return "ScutumPay"
	default:
		return strings.TrimSpace(s)
	}
}

func ExpandSchemes(spec string) []string {
	spec = strings.TrimSpace(spec)
	if spec == "" || strings.EqualFold(spec, "all") {
		return []string{"ScutumPay", "Concurrency", "PayHub", "HyperPay"}
	}
	parts := strings.Split(spec, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]bool)
	for _, p := range parts {
		s := NormalizeScheme(p)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}

func Run(cfg Config) RunOutput {
	if cfg.NumNode <= 1 {
		cfg.NumNode = 200
	}
	if cfg.OfferedTPS <= 0 {
		cfg.OfferedTPS = 10000
	}
	if cfg.DurationSeconds <= 0 {
		cfg.DurationSeconds = 40
	}
	if cfg.SampleStepSeconds <= 0 {
		cfg.SampleStepSeconds = 1
	}
	if cfg.EpochSeconds <= 0 {
		cfg.EpochSeconds = 30
	}
	if cfg.InitialBalance <= 0 {
		cfg.InitialBalance = 100
	}
	if cfg.RechargeAmount <= 0 {
		cfg.RechargeAmount = 200
	}
	if cfg.AmountMin <= 0 {
		cfg.AmountMin = 3
	}
	if cfg.AmountMax < cfg.AmountMin {
		cfg.AmountMax = cfg.AmountMin
	}
	if cfg.SaturationWindowS <= 0 {
		cfg.SaturationWindowS = 3
	}
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}
	if len(cfg.Schemes) == 0 {
		cfg.Schemes = []string{"ScutumPay", "Concurrency", "PayHub", "HyperPay"}
	}

	out := RunOutput{}
	for i, scheme := range cfg.Schemes {
		c := cfg
		c.Seed += int64(i) * 1000003
		samples, summary := runOne(NormalizeScheme(scheme), c)
		out.Samples = append(out.Samples, samples...)
		out.Events = append(out.Events, summary)
	}
	return out
}

// ----------------------------------------------------------------------
// Concurrency 预结算模拟：每个节点在 epoch 内只有一次预结算机会，
// 均匀分布在 (0, epochMs) 区间。
// 预结算前的交易完成 -> 资金在预结算时入账
// 预结算后的交易完成 -> 资金在 epoch 结束时入账
// ----------------------------------------------------------------------

func preSettleOffsetMs(nodeID, numNode, epochMs int) int {
	if numNode <= 1 {
		return epochMs / 2
	}
	// 均匀分布在 (0, epochMs) 区间
	return int(float64(nodeID+1) * float64(epochMs) / float64(numNode+1))
}

func runOne(scheme string, cfg Config) ([]Sample, EventSummary) {
	// 非 Concurrency 方案使用原始模拟
	if scheme != "Concurrency" {
		return runOneLegacy(scheme, cfg)
	}

	rng := rand.New(rand.NewSource(cfg.Seed))
	epochMs := cfg.EpochSeconds * 1000

	// 已结算余额（可立即用于支付）和待结算余额（已确认但尚未到结算时间）
	settled := make([]int, cfg.NumNode)
	pending := make([]int, cfg.NumNode)
	for i := range settled {
		settled[i] = cfg.InitialBalance
	}

	// 每个节点的预结算时间点（毫秒，相对于全局时间）
	preSettleTime := make([]int, cfg.NumNode)
	for i := 0; i < cfg.NumNode; i++ {
		preSettleTime[i] = preSettleOffsetMs(i, cfg.NumNode, epochMs)
	}

	// 记录每个节点是否已经发生过预结算
	preSettled := make([]bool, cfg.NumNode)

	pq := &eventPQ{}
	heap.Init(pq)

	durationMs := cfg.DurationSeconds * 1000
	sampleStepMs := cfg.SampleStepSeconds * 1000
	rechargeAtMs := int(math.Round(cfg.RechargeAtSeconds * 1000.0))
	if cfg.RechargeAtSeconds < 0 {
		rechargeAtMs = -1
	}
	saturationWindowMs := cfg.SaturationWindowS * 1000

	generated, accepted, invalid, finished := 0, 0, 0, 0
	recharged := false
	rechargeTimeMs := -1
	finishedBeforeRecharge := 0
	lastFinishedAtMs := 0
	samples := make([]Sample, 0, cfg.DurationSeconds/cfg.SampleStepSeconds+4)

	// 预先安排每个节点的预结算事件（仅当预结算时间在实验时长内）
	for node := 0; node < cfg.NumNode; node++ {
		ts := preSettleTime[node]
		if ts <= durationMs {
			heap.Push(pq, &event{atMs: ts, kind: evPreSettle, receiver: node})
		}
	}
	// 预先安排 epoch 边界结算事件
	epochBoundary := epochMs
	for epochBoundary <= durationMs {
		heap.Push(pq, &event{atMs: epochBoundary, kind: evEpochEnd})
		epochBoundary += epochMs
	}

	for now := 0; now <= durationMs; now++ {
		// 处理所有到期的事件
		for pq.Len() > 0 && (*pq)[0].atMs <= now {
			ev := heap.Pop(pq).(*event)
			switch ev.kind {
			case evAccept:
				if settled[ev.sender] >= ev.amount {
					settled[ev.sender] -= ev.amount
					accepted++
					completeAt := now + networkDelayMs(rng) + networkDelayMs(rng) // 两次网络延迟
					heap.Push(pq, &event{atMs: completeAt, kind: evComplete, sender: ev.sender, receiver: ev.receiver, amount: ev.amount})
				} else {
					invalid++
				}
			case evComplete:
				finished++
				lastFinishedAtMs = now
				// 根据接收方的预结算时间决定何时入账
				if !preSettled[ev.receiver] && now <= preSettleTime[ev.receiver] {
					// 交易完成在预结算之前：加入待结算，等待预结算事件
					pending[ev.receiver] += ev.amount
				} else {
					// 交易完成在预结算之后（或节点已经预结算过）：只能等待 epoch 结束
					pending[ev.receiver] += ev.amount
				}
			case evPreSettle:
				node := ev.receiver
				if !preSettled[node] {
					// 将该节点所有待结算金额转入已结算
					if pending[node] > 0 {
						settled[node] += pending[node]
						pending[node] = 0
					}
					preSettled[node] = true
				}
			case evEpochEnd:
				// epoch 结束时，将所有节点的待结算余额转入已结算
				for node := 0; node < cfg.NumNode; node++ {
					if pending[node] > 0 {
						settled[node] += pending[node]
						pending[node] = 0
					}
				}
			}
		}

		// 充值逻辑
		if !recharged {
			shouldRecharge := false
			if rechargeAtMs >= 0 && now == rechargeAtMs {
				shouldRecharge = true
			}
			if rechargeAtMs < 0 && now > 0 && now-lastFinishedAtMs >= saturationWindowMs && finished > 0 {
				shouldRecharge = true
			}
			if shouldRecharge {
				for i := range settled {
					settled[i] += cfg.RechargeAmount
				}
				recharged = true
				rechargeTimeMs = now
				finishedBeforeRecharge = finished
			}
		}

		// 生成交易
		if now < durationMs {
			numToGenerate := generatedInThisMs(cfg.OfferedTPS, now)
			for i := 0; i < numToGenerate; i++ {
				sender := chooseSender(cfg.Dist, cfg.NumNode, rng)
				receiver := rng.Intn(cfg.NumNode - 1)
				if receiver >= sender {
					receiver++
				}
				amount := cfg.AmountMin + rng.Intn(cfg.AmountMax-cfg.AmountMin+1)
				generated++
				// Concurrency 接受交易没有额外延迟
				heap.Push(pq, &event{atMs: now, kind: evAccept, sender: sender, receiver: receiver, amount: amount})
			}
		}

		// 采样
		if now%sampleStepMs == 0 || now == durationMs {
			balanceSum := 0
			active := 0
			for i := 0; i < cfg.NumNode; i++ {
				total := settled[i] + pending[i]
				balanceSum += total
				if settled[i] >= cfg.AmountMin {
					active++
				}
			}
			samples = append(samples, Sample{
				Scheme:             scheme,
				TimeSeconds:        float64(now) / 1000.0,
				CumulativeFinished: finished,
				BalanceSum:         balanceSum,
				ActiveNodes:        active,
				Generated:          generated,
				Accepted:           accepted,
				Invalid:            invalid,
				Recharged:          recharged,
			})
		}
	}

	// 实验结束后，再处理一小段时间内的残余事件（避免丢失最后完成的交易）
	drainLimit := durationMs + maxPathDelayMsConcurrency(cfg.EpochSeconds)
	for pq.Len() > 0 && (*pq)[0].atMs <= drainLimit {
		ev := heap.Pop(pq).(*event)
		switch ev.kind {
		case evComplete:
			finished++
			// 残余的完成事件不再入账（因为实验已结束，只计数完成）
		case evPreSettle, evEpochEnd, evCredit:
			// 忽略结算事件
		}
	}

	if rechargeTimeMs < 0 {
		rechargeTimeMs = rechargeAtMs
	}
	summary := EventSummary{
		Scheme:                   scheme,
		RechargeTimeSeconds:      float64(rechargeTimeMs) / 1000.0,
		CumulativeBeforeRecharge: finishedBeforeRecharge,
		CumulativeFinal:          finished,
		Generated:                generated,
		Accepted:                 accepted,
		Invalid:                  invalid,
		InitialBalance:           cfg.InitialBalance,
		RechargeAmount:           cfg.RechargeAmount,
		AmountMin:                cfg.AmountMin,
		AmountMax:                cfg.AmountMax,
		CreditReceiver:           true, // Concurrency 总是启用接收者信用
	}
	return samples, summary
}

// maxPathDelayMsConcurrency 返回 Concurrency 的额外 drain 时间（一个 epoch）
func maxPathDelayMsConcurrency(epochSeconds int) int {
	return epochSeconds*1000 + 200
}

// ----------------------------------------------------------------------
// 原始模拟（用于 ScutumPay, PayHub, HyperPay）
// ----------------------------------------------------------------------

func runOneLegacy(scheme string, cfg Config) ([]Sample, EventSummary) {
	rng := rand.New(rand.NewSource(cfg.Seed))
	balances := make([]int, cfg.NumNode)
	for i := range balances {
		balances[i] = cfg.InitialBalance
	}

	pq := &eventPQ{}
	heap.Init(pq)

	durationMs := cfg.DurationSeconds * 1000
	sampleStepMs := cfg.SampleStepSeconds * 1000
	rechargeAtMs := int(math.Round(cfg.RechargeAtSeconds * 1000.0))
	if cfg.RechargeAtSeconds < 0 {
		rechargeAtMs = -1
	}
	saturationWindowMs := cfg.SaturationWindowS * 1000

	generated, accepted, invalid, finished := 0, 0, 0, 0
	recharged := false
	rechargeTimeMs := -1
	finishedBeforeRecharge := 0
	lastFinishedAtMs := 0
	samples := make([]Sample, 0, cfg.DurationSeconds/cfg.SampleStepSeconds+4)

	for now := 0; now <= durationMs; now++ {
		for pq.Len() > 0 && (*pq)[0].atMs <= now {
			ev := heap.Pop(pq).(*event)
			switch ev.kind {
			case evAccept:
				if balances[ev.sender] >= ev.amount {
					balances[ev.sender] -= ev.amount
					accepted++
					completeAt := completionTimeMs(scheme, now, ev.receiver, cfg, rng)
					heap.Push(pq, &event{atMs: completeAt, kind: evComplete, sender: ev.sender, receiver: ev.receiver, amount: ev.amount})
				} else {
					invalid++
				}
			case evComplete:
				finished++
				lastFinishedAtMs = now
				if shouldCreditReceiver(scheme, cfg) {
					if scheme == "PayHub" {
						creditAt := nextEpochBoundaryMs(now, cfg.EpochSeconds)
						heap.Push(pq, &event{atMs: creditAt, kind: evCredit, receiver: ev.receiver, amount: ev.amount})
					} else {
						balances[ev.receiver] += ev.amount
					}
				}
			case evCredit:
				balances[ev.receiver] += ev.amount
			}
		}

		if !recharged {
			shouldRecharge := false
			if rechargeAtMs >= 0 && now == rechargeAtMs {
				shouldRecharge = true
			}
			if rechargeAtMs < 0 && now > 0 && now-lastFinishedAtMs >= saturationWindowMs && finished > 0 {
				shouldRecharge = true
			}
			if shouldRecharge {
				for i := range balances {
					balances[i] += cfg.RechargeAmount
				}
				recharged = true
				rechargeTimeMs = now
				finishedBeforeRecharge = finished
			}
		}

		if now < durationMs {
			numToGenerate := generatedInThisMs(cfg.OfferedTPS, now)
			for i := 0; i < numToGenerate; i++ {
				sender := chooseSender(cfg.Dist, cfg.NumNode, rng)
				receiver := rng.Intn(cfg.NumNode - 1)
				if receiver >= sender {
					receiver++
				}
				amount := cfg.AmountMin + rng.Intn(cfg.AmountMax-cfg.AmountMin+1)
				generated++
				acceptAt := acceptTimeMs(scheme, now, rng)
				heap.Push(pq, &event{atMs: acceptAt, kind: evAccept, sender: sender, receiver: receiver, amount: amount})
			}
		}

		if now%sampleStepMs == 0 || now == durationMs {
			samples = append(samples, Sample{
				Scheme:             scheme,
				TimeSeconds:        float64(now) / 1000.0,
				CumulativeFinished: finished,
				BalanceSum:         sumBalances(balances),
				ActiveNodes:        activeNodes(balances, cfg.AmountMin),
				Generated:          generated,
				Accepted:           accepted,
				Invalid:            invalid,
				Recharged:          recharged,
			})
		}
	}

	drainLimit := durationMs + maxPathDelayMs(scheme, cfg)
	for pq.Len() > 0 && (*pq)[0].atMs <= drainLimit {
		ev := heap.Pop(pq).(*event)
		switch ev.kind {
		case evComplete:
			finished++
			if shouldCreditReceiver(scheme, cfg) {
				if scheme == "PayHub" {
					creditAt := nextEpochBoundaryMs(ev.atMs, cfg.EpochSeconds)
					if creditAt <= drainLimit {
						heap.Push(pq, &event{atMs: creditAt, kind: evCredit, receiver: ev.receiver, amount: ev.amount})
					}
				} else {
					balances[ev.receiver] += ev.amount
				}
			}
		case evCredit:
			balances[ev.receiver] += ev.amount
		}
	}

	if rechargeTimeMs < 0 {
		rechargeTimeMs = rechargeAtMs
	}
	summary := EventSummary{
		Scheme:                   scheme,
		RechargeTimeSeconds:      float64(rechargeTimeMs) / 1000.0,
		CumulativeBeforeRecharge: finishedBeforeRecharge,
		CumulativeFinal:          finished,
		Generated:                generated,
		Accepted:                 accepted,
		Invalid:                  invalid,
		InitialBalance:           cfg.InitialBalance,
		RechargeAmount:           cfg.RechargeAmount,
		AmountMin:                cfg.AmountMin,
		AmountMax:                cfg.AmountMax,
		CreditReceiver:           cfg.CreditReceiver,
	}
	return samples, summary
}

// 辅助函数（原始版本）
func generatedInThisMs(tps int, ms int) int {
	base := tps / 1000
	rem := tps % 1000
	if rem <= 0 {
		return base
	}
	if ms%1000 < rem {
		return base + 1
	}
	return base
}

func chooseSender(dist string, n int, rng *rand.Rand) int {
	switch strings.ToLower(dist) {
	case "gaussian":
		mean := float64(n-1) / 2.0
		std := math.Max(float64(n)/6.0, 1.0)
		v := int(math.Round(rng.NormFloat64()*std + mean))
		if v < 0 {
			v = 0
		}
		if v >= n {
			v = n - 1
		}
		return v
	case "poisson":
		lambda := float64(n-1) / 2.0
		v := int(math.Round(rng.NormFloat64()*math.Sqrt(lambda) + lambda))
		if v < 0 {
			v = 0
		}
		if v >= n {
			v = n - 1
		}
		return v
	default:
		return rng.Intn(n)
	}
}

func acceptTimeMs(scheme string, now int, rng *rand.Rand) int {
	switch scheme {
	case "Concurrency":
		return now
	case "HyperPay":
		return now + networkDelayMs(rng)
	case "ScutumPay":
		return now + networkDelayMs(rng)
	case "PayHub":
		fallthrough
	default:
		return now + networkDelayMs(rng)
	}
}

func completionTimeMs(scheme string, acceptedAt int, receiver int, cfg Config, rng *rand.Rand) int {
	switch scheme {
	case "Concurrency":
		return acceptedAt + networkDelayMs(rng) + networkDelayMs(rng)
	case "HyperPay":
		return acceptedAt
	case "ScutumPay":
		return acceptedAt + networkDelayMs(rng) + networkDelayMs(rng)
	case "PayHub":
		fallthrough
	default:
		return acceptedAt + networkDelayMs(rng) + networkDelayMs(rng) + networkDelayMs(rng) + networkDelayMs(rng)
	}
}

func shouldCreditReceiver(scheme string, cfg Config) bool {
	if scheme == "Concurrency" {
		return true
	}
	if scheme == "PayHub" {
		return true
	}
	return cfg.CreditReceiver
}

func nextEpochBoundaryMs(t int, epochSeconds int) int {
	if epochSeconds <= 0 {
		epochSeconds = 30
	}
	period := epochSeconds * 1000
	if period <= 0 {
		period = 30000
	}
	return ((t / period) + 1) * period
}

func networkDelayMs(rng *rand.Rand) int {
	return 100 + rng.Intn(40) - 20
}

func maxPathDelayMs(scheme string, cfg Config) int {
	switch scheme {
	case "Concurrency":
		return 300
	case "PayHub":
		return 600
	case "ScutumPay":
		return 400
	case "HyperPay":
		return 200
	default:
		return 1000
	}
}

func sumBalances(balances []int) int {
	s := 0
	for _, b := range balances {
		s += b
	}
	return s
}

func activeNodes(balances []int, minAmount int) int {
	c := 0
	for _, b := range balances {
		if b >= minAmount {
			c++
		}
	}
	return c
}

func WriteSamplesCSV(path string, samples []Sample) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	if err := w.Write([]string{"scheme", "time_s", "cumulative_finished", "balance_sum", "active_nodes", "generated", "accepted", "invalid", "recharged"}); err != nil {
		return err
	}
	sort.SliceStable(samples, func(i, j int) bool {
		if samples[i].Scheme == samples[j].Scheme {
			return samples[i].TimeSeconds < samples[j].TimeSeconds
		}
		return samples[i].Scheme < samples[j].Scheme
	})
	for _, s := range samples {
		if err := w.Write([]string{
			s.Scheme,
			fmt.Sprintf("%.3f", s.TimeSeconds),
			fmt.Sprint(s.CumulativeFinished),
			fmt.Sprint(s.BalanceSum),
			fmt.Sprint(s.ActiveNodes),
			fmt.Sprint(s.Generated),
			fmt.Sprint(s.Accepted),
			fmt.Sprint(s.Invalid),
			fmt.Sprint(s.Recharged),
		}); err != nil {
			return err
		}
	}
	return w.Error()
}

func WriteEventsCSV(path string, events []EventSummary) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	if err := w.Write([]string{"scheme", "recharge_time_s", "cumulative_before_recharge", "cumulative_final", "generated", "accepted", "invalid", "initial_balance", "recharge_amount", "amount_min", "amount_max", "credit_receiver"}); err != nil {
		return err
	}
	sort.SliceStable(events, func(i, j int) bool { return events[i].Scheme < events[j].Scheme })
	for _, e := range events {
		if err := w.Write([]string{
			e.Scheme,
			fmt.Sprintf("%.3f", e.RechargeTimeSeconds),
			fmt.Sprint(e.CumulativeBeforeRecharge),
			fmt.Sprint(e.CumulativeFinal),
			fmt.Sprint(e.Generated),
			fmt.Sprint(e.Accepted),
			fmt.Sprint(e.Invalid),
			fmt.Sprint(e.InitialBalance),
			fmt.Sprint(e.RechargeAmount),
			fmt.Sprint(e.AmountMin),
			fmt.Sprint(e.AmountMax),
			fmt.Sprint(e.CreditReceiver),
		}); err != nil {
			return err
		}
	}
	return w.Error()
}
