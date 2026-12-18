package sim

import (
	"container/heap"
	"crypto/ecdsa"
	"crypto/sha256"
	"fmt"
	"hash"
	"strings"
	"time"
)

type event struct {
	at  time.Duration
	seq uint64
	run func()
}

type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at == h[j].at {
		return h[i].seq < h[j].seq
	}
	return h[i].at < h[j].at
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(v any)   { *h = append(*h, v.(event)) }
func (h *eventHeap) Pop() any {
	last := len(*h) - 1
	v := (*h)[last]
	(*h)[last] = event{}
	*h = (*h)[:last]
	return v
}

type engine struct {
	config         Config
	protocol       Protocol
	now            time.Duration
	seq            uint64
	events         eventHeap
	keys           []*ecdsa.PrivateKey
	balances       []int64
	cpus           []nodeCPU
	links          map[linkKey]*link
	epochs         []*Epoch
	completed      int
	lastDone       time.Duration
	lastDelivery   time.Duration
	failure        string
	receiptTimes   histogram
	recipientTimes histogram
	commitTimes    histogram
}

type Epoch struct {
	ID     int
	Config Config
	Start  time.Duration
	End    time.Duration

	engine    *engine
	stats     EpochStats
	offerTime []time.Duration
	flags     []uint8
	trace     hash.Hash
	done      bool
	next      bool
}

func (e *Epoch) Now() time.Duration { return e.engine.now }
func (e *Epoch) IsDone() bool       { return e.done }

// At schedules an action on the experiment's clock.
func (e *Epoch) At(at time.Duration, fn func()) {
	if at < e.engine.now {
		panic("cannot schedule an event in the past")
	}
	e.engine.seq++
	heap.Push(&e.engine.events, event{at: at, seq: e.engine.seq, run: fn})
}

// StartNext permits PipePay's next trading window to overlap this epoch's seal.
func (e *Epoch) StartNext() {
	if e.next || e.ID >= e.Config.Epochs || e.engine.failure != "" {
		return
	}
	e.next = true
	e.At(e.Now(), func() { e.engine.start(e.ID + 1) })
}

func (e *Epoch) Done() {
	if e.done || e.engine.failure != "" {
		return
	}
	if e.Now() < e.End {
		e.At(e.End, e.Done)
		return
	}
	if !e.stats.BalanceChecked {
		e.Fail("protocol completed without a reconciled checkpoint")
		return
	}
	e.done = true
	e.stats.DoneNS = int64(e.Now())
	e.engine.completed++
	e.engine.lastDone = e.Now()
	e.StartNext()
}

func (e *Epoch) Fail(reason string) {
	if e.engine.failure == "" {
		e.engine.failure = fmt.Sprintf("epoch %d: %s", e.ID, reason)
	}
}

func (r *engine) start(id int) {
	cfg := r.config
	e := &Epoch{
		ID:        id,
		Config:    cfg,
		Start:     r.now,
		End:       r.now + cfg.Window,
		engine:    r,
		offerTime: make([]time.Duration, cfg.Total),
		flags:     make([]uint8, cfg.Total),
		trace:     sha256.New(),
		stats: EpochStats{
			Epoch: id, StartNS: int64(r.now), OfferEndNS: int64(r.now + cfg.Window),
			Planned: cfg.Total, RejectReasons: make(map[string]int), Network: make(map[string]Traffic),
		},
	}
	r.epochs = append(r.epochs, e)
	r.protocol.Start(e)
	e.scheduleWorkload()
	e.At(e.End, func() {
		e.stats.CutoffAdmitted = e.stats.Admitted
		e.stats.CutoffReceipted = e.stats.Receipted
		e.stats.CutoffRejected = e.stats.Rejected
		r.protocol.Close(e)
	})
	e.At(e.End+cfg.MaxDrain, func() {
		if !e.done {
			e.Fail("protocol did not complete its epoch within the drain limit")
		}
	})
}

func Run(cfg Config, protocol Protocol) (RunResult, error) {
	cfg.Dist = strings.ToLower(cfg.Dist)
	if cfg.CPUQueue == 0 {
		cfg.CPUQueue = 8192
	}
	if cfg.Nodes < 3 || cfg.Epochs < 1 || cfg.Total < 1 || cfg.Window <= 0 ||
		cfg.LinkMbps < 1 || cfg.LinkQueue < 0 || cfg.MaxDrain <= 0 || cfg.CPUWorkers < 1 || cfg.CPUQueue < 1 ||
		cfg.InitialBalance < 0 || (cfg.Dist != "uniform" && cfg.Dist != "gaussian" && cfg.Dist != "poisson") {
		return RunResult{}, fmt.Errorf("invalid experiment configuration")
	}
	keys, err := createKeys(cfg.Nodes)
	if err != nil {
		return RunResult{}, err
	}
	r := &engine{
		config: cfg, protocol: protocol, keys: keys, cpus: make([]nodeCPU, cfg.Nodes),
		links: make(map[linkKey]*link), receiptTimes: make(histogram), recipientTimes: make(histogram), commitTimes: make(histogram),
	}
	r.balances = make([]int64, cfg.Nodes)
	for i := range r.balances {
		r.balances[i] = cfg.InitialBalance
	}
	r.start(1)
	for len(r.events) != 0 && r.failure == "" {
		next := heap.Pop(&r.events).(event)
		r.now = next.at
		next.run()
	}
	if r.failure == "" && r.completed != cfg.Epochs {
		r.failure = "event queue drained before all epochs completed"
	}
	return r.result(), nil
}

type cpuTask struct {
	epoch *Epoch
	work  func()
	done  func()
}

type nodeCPU struct {
	active int
	queue  []cpuTask
	head   int
}

// CPU executes actual local work to measure its elapsed service time. A virtual
// worker remains occupied for that amount of simulated time. All model callbacks
// run serially and the work callback must not initiate network sends.
func (e *Epoch) CPU(node int, work func(), done func()) {
	cpu := &e.engine.cpus[node]
	cpu.queue = append(cpu.queue, cpuTask{epoch: e, work: work, done: done})
	e.engine.runCPU(node)
}

// TryCPU bounds new payment work without discarding control messages or
// leaving a partially committed payment unprocessed.
func (e *Epoch) TryCPU(node int, work func(), done func()) bool {
	cpu := &e.engine.cpus[node]
	if len(cpu.queue)-cpu.head >= e.Config.CPUQueue {
		return false
	}
	e.CPU(node, work, done)
	return true
}

func (r *engine) runCPU(node int) {
	cpu := &r.cpus[node]
	for cpu.active < r.config.CPUWorkers && cpu.head < len(cpu.queue) {
		task := cpu.queue[cpu.head]
		cpu.queue[cpu.head] = cpuTask{}
		cpu.head++
		if cpu.head == len(cpu.queue) {
			cpu.queue = nil
			cpu.head = 0
		}
		cpu.active++
		started := time.Now()
		task.work()
		duration := time.Since(started)
		task.epoch.stats.CPUWorkNS += int64(duration)
		task.epoch.At(r.now+duration, func() {
			cpu.active--
			if task.done != nil {
				task.done()
			}
			r.runCPU(node)
		})
	}
}
