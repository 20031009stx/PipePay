package ScutumPay

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"src/Utils"
	"src/benchload"

	"github.com/ethereum/go-ethereum/crypto"
)

var numNode int
var initBalance int
var targetTPS int
var tradingPhaseSecond int

type TxRequest struct {
	Id         int
	Epoch      int
	Payer      int
	Payee      int
	Amount     int
	Supervisor int
	Timestamp  int64
	PayerSig   string
	PrimarySig string
	BackupSig  string

	startTime time.Time
}

type SyncRequest struct {
	Tx         TxRequest
	PrimaryID  int
	BackupID   int
	PrimarySig string
}

type SyncAck struct {
	Epoch    int
	TxId     int
	BackupID int
	Sig      string
}

type syncEnvelope struct {
	Req   SyncRequest
	Reply chan SyncAck
}

type ChannelState struct {
	Epoch       int
	SupervisorA int
	SupervisorB int
	BalanceRoot int
	Finished    int
}

type StateAck struct {
	Epoch  int
	NodeId int
	Sig    string
}

type Node struct {
	id      int
	balance int
	priKey  *ecdsa.PrivateKey
	pubAddr string

	taskChan chan struct{}
	reqChan  chan TxRequest
	syncChan chan syncEnvelope
}

type epochRuntime struct {
	epoch     int
	leaderA   int
	leaderB   int
	nodes     map[int]*Node
	balance   map[int]int
	balanceMu sync.Mutex
	completed int64
	txID      int64
	reqWG     sync.WaitGroup
}

func (node *Node) sign(msg interface{}) string {
	msgMarshal, err := json.Marshal(msg)
	if err != nil {
		fmt.Printf("node %v sign err=%v\n", node.id, err)
		os.Exit(-1)
	}
	msgHash := sha256.Sum256(msgMarshal)
	sig, err := crypto.Sign(msgHash[:], node.priKey)
	if err != nil {
		fmt.Printf("node %v sign err=%v\n", node.id, err)
		os.Exit(-1)
	}
	return hex.EncodeToString(sig)
}

func createNode(id int, balance int, channelCap int, taskCap int) *Node {
	key, err := crypto.GenerateKey()
	if err != nil {
		fmt.Println("createNode error: ", err.Error())
		os.Exit(1)
	}
	return &Node{
		id:       id,
		balance:  balance,
		priKey:   key,
		pubAddr:  crypto.PubkeyToAddress(key.PublicKey).Hex(),
		taskChan: make(chan struct{}, taskCap),
		reqChan:  make(chan TxRequest, channelCap),
		syncChan: make(chan syncEnvelope, channelCap),
	}
}

func supervisorPair(epoch int) (int, int) {
	if numNode <= 1 {
		return 0, 0
	}
	// ScutumPay elects two supervisory users. In this benchmark all nodes start
	// with equal reputation, so we rotate the two supervisors to avoid giving a
	// permanent advantage or burden to a fixed node.
	a := (epoch - 1) % numNode
	b := epoch % numNode
	if b == a {
		b = (b + 1) % numNode
	}
	return a, b
}

func (rt *epochRuntime) choosePayee(payer int) int {
	if numNode <= 1 {
		return payer
	}
	for {
		p := rand.Intn(numNode)
		if p != payer {
			return p
		}
	}
}

func (rt *epochRuntime) chooseSupervisor() int {
	if rand.Intn(2) == 0 {
		return rt.leaderA
	}
	return rt.leaderB
}

func sendTxRequest(ctx context.Context, to *Node, tx TxRequest) bool {
	bytes := Utils.CountBytes(tx)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return false
	case to.reqChan <- tx:
		return true
	}
}

func sendSync(ctx context.Context, to *Node, req SyncRequest, reply chan SyncAck) bool {
	bytes := Utils.CountBytes(req)
	Utils.NetworkDelay(bytes)
	env := syncEnvelope{Req: req, Reply: reply}
	select {
	case <-ctx.Done():
		return false
	case to.syncChan <- env:
		return true
	}
}

func sendFeedback(ctx context.Context, tx TxRequest) {
	// ScutumPay's primary supervisor sends feedback to payer and payee after the
	// synchronized transaction is accepted. Feedback is modeled as two bounded
	// network messages but is not allowed to extend the transaction phase.
	feedback := struct {
		Epoch int
		TxId  int
		Payer int
		Payee int
		SigA  string
		SigB  string
	}{Epoch: tx.Epoch, TxId: tx.Id, Payer: tx.Payer, Payee: tx.Payee, SigA: tx.PrimarySig, SigB: tx.BackupSig}
	bytes := Utils.CountBytes(feedback)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
	}
	Utils.NetworkDelay(bytes)
}

func (rt *epochRuntime) senderTx(ctx context.Context, node *Node, txStart time.Time) {
	txID := int(atomic.AddInt64(&rt.txID, 1))
	sup := rt.chooseSupervisor()
	tx := TxRequest{
		Id:         txID,
		Epoch:      rt.epoch,
		Payer:      node.id,
		Payee:      rt.choosePayee(node.id),
		Amount:     1,
		Supervisor: sup,
		Timestamp:  txStart.UnixNano(),
		startTime:  txStart,
	}
	tx.PayerSig = node.sign(tx)
	sendTxRequest(ctx, rt.nodes[sup], tx)
}

func (rt *epochRuntime) taskLoop(ctx context.Context, node *Node) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-node.taskChan:
			txStart := time.Now()
			go rt.senderTx(ctx, node, txStart)
		}
	}
}

func (rt *epochRuntime) requestLoop(ctx context.Context, supervisor *Node) {
	for {
		select {
		case <-ctx.Done():
			return
		case tx := <-supervisor.reqChan:
			rt.reqWG.Add(1)
			go func(t TxRequest) {
				defer rt.reqWG.Done()
				rt.handlePrimary(ctx, supervisor, t)
			}(tx)
		}
	}
}

func (rt *epochRuntime) syncLoop(ctx context.Context, supervisor *Node) {
	for {
		select {
		case <-ctx.Done():
			return
		case env := <-supervisor.syncChan:
			// Handle backup confirmations concurrently. If this loop calls
			// handleBackup synchronously, the 100ms NetworkDelay in Utils makes each
			// supervisor process only about 10 sync requests per second, which
			// incorrectly caps ScutumPay around 20 TPS under the two-supervisor model.
			go rt.handleBackup(ctx, supervisor, env)
		}
	}
}

func (rt *epochRuntime) handleBackup(ctx context.Context, backup *Node, env syncEnvelope) {
	ack := SyncAck{
		Epoch:    env.Req.Tx.Epoch,
		TxId:     env.Req.Tx.Id,
		BackupID: backup.id,
		Sig:      backup.sign(env.Req),
	}
	bytes := Utils.CountBytes(ack)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	case env.Reply <- ack:
	default:
		// The primary may have timed out at the strict epoch boundary.
	}
}

func (rt *epochRuntime) handlePrimary(ctx context.Context, primary *Node, tx TxRequest) {
	if tx.Epoch != rt.epoch {
		return
	}

	rt.balanceMu.Lock()
	if rt.balance[tx.Payer] < tx.Amount {
		rt.balanceMu.Unlock()
		return
	}
	rt.balanceMu.Unlock()

	tx.PrimarySig = primary.sign(tx)
	backupID := rt.leaderB
	if primary.id == rt.leaderB {
		backupID = rt.leaderA
	}
	req := SyncRequest{Tx: tx, PrimaryID: primary.id, BackupID: backupID, PrimarySig: tx.PrimarySig}
	ackCh := make(chan SyncAck, 1)
	if !sendSync(ctx, rt.nodes[backupID], req, ackCh) {
		return
	}

	var ack SyncAck
	select {
	case <-ctx.Done():
		return
	case ack = <-ackCh:
	}
	if ack.TxId != tx.Id || ack.Epoch != tx.Epoch {
		return
	}
	tx.BackupSig = ack.Sig

	rt.balanceMu.Lock()
	if rt.balance[tx.Payer] < tx.Amount {
		rt.balanceMu.Unlock()
		return
	}
	rt.balance[tx.Payer] -= tx.Amount
	rt.balance[tx.Payee] += tx.Amount
	rt.balanceMu.Unlock()

	select {
	case <-ctx.Done():
		return
	default:
		atomic.AddInt64(&rt.completed, 1)
		go sendFeedback(ctx, tx)
	}
}

func feedPacedCtx(ctx context.Context, ch chan<- struct{}, count int, duration time.Duration) {
	if count <= 0 {
		return
	}
	if duration <= 0 {
		for i := 0; i < count; i++ {
			select {
			case <-ctx.Done():
				return
			case ch <- struct{}{}:
			}
		}
		return
	}
	interval := duration / time.Duration(count)
	if interval <= 0 {
		interval = time.Microsecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for i := 0; i < count; i++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		select {
		case <-ctx.Done():
			return
		case ch <- struct{}{}:
		}
	}
}

func (rt *epochRuntime) updateStage(epochStart time.Time, finished int) float64 {
	state := ChannelState{
		Epoch:       rt.epoch,
		SupervisorA: rt.leaderA,
		SupervisorB: rt.leaderB,
		Finished:    finished,
	}
	rt.balanceMu.Lock()
	for _, b := range rt.balance {
		state.BalanceRoot += b
	}
	rt.balanceMu.Unlock()

	ackChan := make(chan StateAck, numNode)
	for _, node := range rt.nodes {
		go func(n *Node) {
			bytes := Utils.CountBytes(state)
			Utils.NetworkDelay(bytes)
			ack := StateAck{Epoch: state.Epoch, NodeId: n.id, Sig: n.sign(state)}
			bytes = Utils.CountBytes(ack)
			Utils.NetworkDelay(bytes)
			ackChan <- ack
		}(node)
	}

	timeout := time.After(time.Duration(tradingPhaseSecond/10+10) * time.Second)
	got := 0
	for got < numNode {
		select {
		case <-ackChan:
			got++
		case <-timeout:
			return time.Since(epochStart).Seconds()
		}
	}
	return time.Since(epochStart).Seconds()
}

func runEpoch(epoch int, n int, e int, totalTxPerEpoch int, distType string, seed int64) benchload.EpochResult {
	capHint := benchload.TargetCap(totalTxPerEpoch, n)
	taskCap := benchload.ChannelCap(totalTxPerEpoch / maxInt(n, 1))
	nodes := make(map[int]*Node, n)
	balance := make(map[int]int, n)
	for i := 0; i < n; i++ {
		nodes[i] = createNode(i, initBalance, capHint, taskCap)
		balance[i] = initBalance
	}

	supA, supB := supervisorPair(epoch)
	rt := &epochRuntime{
		epoch:   epoch,
		leaderA: supA,
		leaderB: supB,
		nodes:   nodes,
		balance: balance,
	}

	counts := benchload.Allocate(totalTxPerEpoch, n, -1, distType, seed+int64(epoch))
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(e)*time.Second)
	defer cancel()
	epochStart := time.Now()

	for _, node := range nodes {
		go rt.taskLoop(ctx, node)
	}
	go rt.requestLoop(ctx, nodes[supA])
	go rt.requestLoop(ctx, nodes[supB])
	go rt.syncLoop(ctx, nodes[supA])
	go rt.syncLoop(ctx, nodes[supB])

	duration := time.Duration(e) * time.Second
	for id, count := range counts {
		node := nodes[id]
		go feedPacedCtx(ctx, node.taskChan, count, duration)
	}

	<-ctx.Done()
	// Strict cutoff: transactions that have not been synchronized and counted
	// before the transaction window closes are not included in this epoch.
	finished := int(atomic.LoadInt64(&rt.completed))
	seconds := rt.updateStage(epochStart, finished)
	if seconds <= 0 {
		seconds = float64(e)
	}
	return benchload.EpochResult{
		Epoch:           epoch,
		LeaderID:        supA,
		Offered:         totalTxPerEpoch,
		Finished:        finished,
		DurationSeconds: seconds,
		TPS:             float64(finished) / seconds,
		Counts:          counts,
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func RunBenchmark(n, e int, totalTxPerEpoch int, epochs int, distType string, seed int64) benchload.Result {
	fmt.Println("ScutumPay")
	numNode = n
	tradingPhaseSecond = e
	targetTPS = totalTxPerEpoch
	initBalance = benchload.InitialBalance(totalTxPerEpoch, epochs)
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	rand.Seed(seed)
	distType = benchload.NormalizeDist(distType)

	benchEpochs := make([]benchload.EpochResult, 0, epochs)
	for epoch := 1; epoch <= epochs; epoch++ {
		ep := runEpoch(epoch, n, e, totalTxPerEpoch, distType, seed)
		benchEpochs = append(benchEpochs, ep)
		fmt.Printf("bench epoch=%d dist=%s offered=%d finished=%d tps=%.2f\n", ep.Epoch, distType, ep.Offered, ep.Finished, ep.TPS)
	}
	// Keep output order deterministic in the embedded per-epoch JSON.
	sort.Slice(benchEpochs, func(i, j int) bool { return benchEpochs[i].Epoch < benchEpochs[j].Epoch })
	res := benchload.Aggregate("ScutumPay", distType, n, e, totalTxPerEpoch, benchEpochs)
	fmt.Printf("bench avg tps: %.2f, avg finished: %.2f\n", res.AvgTPS, res.AvgFinished)
	return res
}
