package Concurrency

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"src/benchload"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
)

var numNode int
var initBalance int
var point float64

var nodesMap map[int]*Node

var finishedTask int64
var makeTaskChan chan TradeStart
var epochDoneChan chan EpochResult

var targetTPS int

var tradingPhaseSecond int

const totalEpochToRun = 10

type Stat struct {
	tradingPhaseMsgCount   int
	tradingPhaseDataSize   int
	consensusPhaseMsgCount int
	consensusPhaseDataSize int

	txCount    int64
	txLatency  []int64
	txDuration int64
}

var statsMu sync.Mutex
var statsByEpoch map[int]*Stat

type txinfo struct {
	Epoch    int
	Sender   int
	Receiver int
	Amount   int
}

type Tx struct {
	txinfo      txinfo
	LeaderSig   string
	SenderSig   string
	ReceiverSig string

	startTime time.Time
	duration  time.Duration
}

type TradeStart struct {
	Epoch    int
	LeaderId int
}

type SubmitRequest struct {
	Epoch    int
	LeaderId int
}

type EpochResult struct {
	Epoch      int
	FinishTask int64
}

type Node struct {
	id      int
	balance int

	state State

	stateMu   sync.Mutex
	stateCond *sync.Cond

	leader Leader

	priKey  *ecdsa.PrivateKey
	pubAddr string

	// recvByEpoch stores transactions received by this node, isolated by epoch.
	recvMu         sync.Mutex
	recvByEpoch    map[int][]Tx
	submitIdxEpoch map[int]int

	// submitMuByEpoch serializes partial/final submissions independently per epoch.
	// This avoids an old epoch submission blocking a new epoch submission.
	submitLockMu    sync.Mutex
	submitMuByEpoch map[int]*sync.Mutex

	// leaderPending stores transactions that reached a leader channel early but were
	// read by another leaderCron. This prevents future-epoch transactions from being
	// discarded when multiple epochs are pipelined.
	leaderPendingMu sync.Mutex
	leaderPending   map[int][]txinfo

	txChan               chan Tx
	txReplyChan          chan Tx
	txLeaderSenderChan   chan txinfo
	txLeaderReceiverChan chan txinfo
	txpreChan            chan SubmitRequest
	txSigChan            chan string

	newStateChan chan State

	tradingPhaseChan chan TradeStart

	taskMu    sync.RWMutex
	taskChans map[int]chan struct{}
}

type Leader struct {
	enrollmentSet map[int]int
	withdrawalSet []int
	txIdGenerator map[int]int
}

func leaderForEpoch(epoch int) int {
	if numNode <= 0 {
		return 0
	}
	return (epoch - 1) % numNode
}

func nextLeaderAfterEpoch(epoch int) int {
	return leaderForEpoch(epoch + 1)
}

func getOrCreateStat(epoch int) *Stat {
	st, ok := statsByEpoch[epoch]
	if !ok {
		st = &Stat{txLatency: make([]int64, 0)}
		statsByEpoch[epoch] = st
	}
	return st
}

func addTradingStat(epoch int, msgCount int, dataSize int) {
	statsMu.Lock()
	st := getOrCreateStat(epoch)
	st.tradingPhaseMsgCount += msgCount
	st.tradingPhaseDataSize += dataSize
	statsMu.Unlock()
}

func addConsensusStat(epoch int, msgCount int, dataSize int) {
	statsMu.Lock()
	st := getOrCreateStat(epoch)
	st.consensusPhaseMsgCount += msgCount
	st.consensusPhaseDataSize += dataSize
	statsMu.Unlock()
}

func addTxLatencyStat(epoch int, duration time.Duration) {
	ms := duration.Milliseconds()
	statsMu.Lock()
	st := getOrCreateStat(epoch)
	st.txCount++
	st.txDuration += ms
	st.txLatency = append(st.txLatency, ms)
	statsMu.Unlock()
}

func meanLatencyMillis(numbers []int64) float64 {
	mean := 0.0
	for _, number := range numbers {
		mean += float64(number)
	}
	return mean / float64(len(numbers))
}

func latencyStdDevMillis(numbers []int64) float64 {
	mean := meanLatencyMillis(numbers)
	total := 0.0
	for _, number := range numbers {
		total += math.Pow(float64(number)-mean, 2)
	}
	variance := total / float64(len(numbers)-1)
	return math.Sqrt(variance)
}

func printAndClearStat(epoch int) {
	statsMu.Lock()
	st := statsByEpoch[epoch]
	if st == nil {
		fmt.Printf("\nepoch: %v\nno stat collected\n", epoch)
		statsMu.Unlock()
		return
	}

	tradeMsg := st.tradingPhaseMsgCount
	consMsg := st.consensusPhaseMsgCount
	tradeData := st.tradingPhaseDataSize
	consData := st.consensusPhaseDataSize

	msgEfficiency := 0.0
	if tradeMsg+consMsg > 0 {
		msgEfficiency = float64(tradeMsg) / float64(tradeMsg+consMsg)
	}
	dataEfficiency := 0.0
	if tradeData+consData > 0 {
		dataEfficiency = float64(tradeData) / float64(tradeData+consData)
	}

	txCount := st.txCount
	latencies := append([]int64(nil), st.txLatency...)
	delete(statsByEpoch, epoch)
	statsMu.Unlock()

	fmt.Printf("\nepoch: %v\nmsgEfficiency: %f, dataEfficiency: %f\ntxCount: %v, txLatency: %v, stdDev: %v\n",
		epoch,
		msgEfficiency,
		dataEfficiency,
		txCount,
		meanLatencyMillis(latencies),
		latencyStdDevMillis(latencies),
	)
}

func (node *Node) setState(newState State) {
	node.stateMu.Lock()
	// Ignore stale state messages. In the pipelined design, delayed broadcasts from
	// old epochs must not overwrite a newer local state.
	if newState.Epoch < node.state.Epoch {
		node.stateMu.Unlock()
		return
	}
	node.state = cloneState(newState)
	if b, ok := newState.Balance[node.id]; ok {
		node.balance = b
	}
	node.stateCond.Broadcast()
	node.stateMu.Unlock()
}

func (node *Node) waitState(epoch int) State {
	node.stateMu.Lock()
	defer node.stateMu.Unlock()
	for node.state.Epoch < epoch {
		node.stateCond.Wait()
	}
	return cloneState(node.state)
}

func cloneState(state State) State {
	cp := State{
		Epoch:    state.Epoch,
		LeaderId: state.LeaderId,
		Balance:  make(map[int]int, len(state.Balance)),
		Sig:      make(map[int]string, len(state.Sig)),
	}
	for k, v := range state.Balance {
		cp.Balance[k] = v
	}
	for k, v := range state.Sig {
		cp.Sig[k] = v
	}
	return cp
}

func (node *Node) Run(initState State) {
	node.setState(initState)

	go node.incomingTxLoop()
	go node.replyLoop()

	for {
		select {
		case newState := <-node.newStateChan:
			node.setState(newState)

		case start := <-node.tradingPhaseChan:
			go node.startEpochTrading(start)
			if start.LeaderId == node.id {
				go node.leaderCron(start.Epoch, start.LeaderId)
			}

		case req := <-node.txpreChan:
			go func(r SubmitRequest) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(float64(tradingPhaseSecond)*0.5)*time.Second)
				defer cancel()
				node.leaderTx(ctx, r.Epoch, r.LeaderId)
			}(req)
		}
	}
}

func (node *Node) incomingTxLoop() {
	for tx := range node.txChan {
		go node.receiverTx(tx)
	}
}

func (node *Node) replyLoop() {
	for txReply := range node.txReplyChan {
		txReply.duration = time.Since(txReply.startTime)
		addTxLatencyStat(txReply.txinfo.Epoch, txReply.duration)
	}
}

func (node *Node) startEpochTrading(start TradeStart) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(tradingPhaseSecond)*time.Second)
	defer cancel()

	// Current-stage leader does not participate in ordinary transactions.
	// It neither generates transactions nor performs final local submission.
	if node.id == start.LeaderId {
		return
	}

	node.taskMu.RLock()
	taskChan := node.taskChans[start.Epoch]
	node.taskMu.RUnlock()

	if taskChan == nil {
		return
	}

	defer func() {
		node.taskMu.Lock()
		delete(node.taskChans, start.Epoch)
		node.taskMu.Unlock()
	}()

	for {
		select {
		case <-ctx.Done():
			goto FINAL_SUBMIT
		case _, ok := <-taskChan:
			if !ok {
				goto FINAL_SUBMIT
			}
			txStartTime := time.Now()
			go node.senderTx(ctx, start.Epoch, start.LeaderId, txStartTime)
		}
	}

FINAL_SUBMIT:
	submitCtx, submitCancel := context.WithTimeout(context.Background(), time.Duration(float64(tradingPhaseSecond)*(point+0.2))*time.Second)
	defer submitCancel()
	node.leaderTx(submitCtx, start.Epoch, start.LeaderId)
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

func (node *Node) getRandomNode(leaderId int) int {
	for {
		nodeId := rand.Intn(numNode)
		if nodeId != node.id && nodeId != leaderId {
			return nodeId
		}
	}
}

func simulateNetworkDelay(bytes int) {
	networkDelayMs := 100 + rand.Intn(40) - 20
	time.Sleep(time.Duration(networkDelayMs) * time.Millisecond)
	time.Sleep(time.Duration(float64(bytes)/2.5) * time.Microsecond)
}

func modeledBytes(msg interface{}) int {
	msgBytes, err := json.Marshal(msg)
	if err != nil {
		fmt.Println("countBytes error: ", err.Error())
		os.Exit(1)
	}
	return len(msgBytes)
}

// senderTx 修改：检查本地已结算余额，避免透支
func (node *Node) senderTx(ctx context.Context, epoch int, leaderId int, txStartTime time.Time) {
	amount := 1
	// 只能使用已结算的余额（node.balance 在上一个 epoch 结束时更新）
	if node.balance < amount {
		return // 余额不足，丢弃交易
	}
	txinfomation := txinfo{
		Epoch:    epoch,
		Sender:   node.id,
		Receiver: node.getRandomNode(leaderId),
		Amount:   amount,
	}
	tx := Tx{
		txinfo:    txinfomation,
		startTime: txStartTime,
	}
	tx.SenderSig = node.sign(tx)
	bytes := modeledBytes(tx)
	simulateNetworkDelay(bytes)

	select {
	case <-ctx.Done():
		return
	case nodesMap[tx.txinfo.Receiver].txChan <- tx:
		addTradingStat(epoch, 1, bytes)
	}
}

func (node *Node) receiverTx(tx Tx) {
	tx.ReceiverSig = node.sign(tx)
	bytes := modeledBytes(tx)
	simulateNetworkDelay(bytes)

	select {
	case nodesMap[tx.txinfo.Sender].txReplyChan <- tx:
		addTradingStat(tx.txinfo.Epoch, 1, bytes)
		node.recvMu.Lock()
		node.recvByEpoch[tx.txinfo.Epoch] = append(node.recvByEpoch[tx.txinfo.Epoch], tx)
		node.recvMu.Unlock()
	default:
		// If the sender's reply channel is temporarily full, block instead of dropping the transaction.
		nodesMap[tx.txinfo.Sender].txReplyChan <- tx
		addTradingStat(tx.txinfo.Epoch, 1, bytes)
		node.recvMu.Lock()
		node.recvByEpoch[tx.txinfo.Epoch] = append(node.recvByEpoch[tx.txinfo.Epoch], tx)
		node.recvMu.Unlock()
	}
}

func (node *Node) getSubmitMu(epoch int) *sync.Mutex {
	node.submitLockMu.Lock()
	defer node.submitLockMu.Unlock()
	mu := node.submitMuByEpoch[epoch]
	if mu == nil {
		mu = &sync.Mutex{}
		node.submitMuByEpoch[epoch] = mu
	}
	return mu
}

func (node *Node) leaderTx(ctx context.Context, epoch int, leaderID int) {
	if leaderID < 0 || leaderID >= numNode {
		return
	}

	mu := node.getSubmitMu(epoch)
	mu.Lock()
	defer mu.Unlock()

	node.recvMu.Lock()
	startIdx := node.submitIdxEpoch[epoch]
	all := node.recvByEpoch[epoch]
	if startIdx >= len(all) {
		node.recvMu.Unlock()
		return
	}
	txs := make([]Tx, len(all[startIdx:]))
	copy(txs, all[startIdx:])
	node.recvMu.Unlock()

	bytes := modeledBytes(txs)
	simulateNetworkDelay(bytes)

	select {
	case <-ctx.Done():
		return
	case nodesMap[leaderID].txSigChan <- node.sign(txs):
	}

	for i, tx := range txs {
		if tx.txinfo.Epoch != epoch {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case nodesMap[leaderID].txLeaderReceiverChan <- tx.txinfo:
			node.recvMu.Lock()
			if node.submitIdxEpoch[epoch] < startIdx+i+1 {
				node.submitIdxEpoch[epoch] = startIdx + i + 1
			}
			node.recvMu.Unlock()
		}
	}
}

type State struct {
	Epoch    int
	LeaderId int
	Balance  map[int]int
	Sig      map[int]string
}

type StateSig struct {
	Epoch  int
	NodeId int
	Sig    string
}

func calculateNextState(state State, txSet []txinfo, enrollmentSet map[int]int, withdrawalSet []int) (State, int64) {
	newState := State{
		Epoch:    state.Epoch + 1,
		LeaderId: leaderForEpoch(state.Epoch + 1),
		Balance:  make(map[int]int),
		Sig:      make(map[int]string),
	}
	for k, v := range state.Balance {
		newState.Balance[k] = v
	}
	for k, v := range enrollmentSet {
		newState.Balance[k] = v
	}
	validTxCount := int64(0)
	for _, tx := range txSet {
		if tx.Epoch != state.Epoch {
			continue
		}
		validTxCount++
		newState.Balance[tx.Sender] -= tx.Amount
		newState.Balance[tx.Receiver] += tx.Amount
	}
	atomic.StoreInt64(&finishedTask, validTxCount)
	fmt.Printf("Epoch: %v, leader %v, nextLeader %v, finishTask: %v\n", state.Epoch, state.LeaderId, newState.LeaderId, validTxCount)
	for _, nodeId := range withdrawalSet {
		delete(newState.Balance, nodeId)
	}
	return newState, validTxCount
}

func (node *Node) stashLeaderTx(currentEpoch int, tx txinfo) {
	if tx.Epoch <= currentEpoch {
		return
	}
	node.leaderPendingMu.Lock()
	node.leaderPending[tx.Epoch] = append(node.leaderPending[tx.Epoch], tx)
	node.leaderPendingMu.Unlock()
}

func (node *Node) takePendingLeaderTx(epoch int) []txinfo {
	node.leaderPendingMu.Lock()
	pending := node.leaderPending[epoch]
	delete(node.leaderPending, epoch)
	node.leaderPendingMu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	out := make([]txinfo, len(pending))
	copy(out, pending)
	return out
}

// leaderCron 修改：增加临时余额跟踪，防止使用本epoch内收到的转入资金
func (node *Node) leaderCron(epoch int, leaderId int) {
	if leaderId != node.id {
		return
	}

	minus := 0.02

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(float64(tradingPhaseSecond)*(1+point-minus))*time.Second)
	defer cancel()
	ctxTrade, cancelTrade := context.WithTimeout(context.Background(), time.Duration(tradingPhaseSecond)*time.Second)
	defer cancelTrade()

	enrollmentSet := make(map[int]int)
	withdrawalSet := make([]int, 0)
	txSet2 := make([]txinfo, 0, boundedCap(targetTPS))
	txSet2 = append(txSet2, node.takePendingLeaderTx(epoch)...)

	availableNodes := make([]*Node, 0, len(nodesMap)-1)
	for id, n := range nodesMap {
		if id != node.id {
			availableNodes = append(availableNodes, n)
		}
	}
	sort.Slice(availableNodes, func(i, j int) bool {
		return availableNodes[i].id < availableNodes[j].id
	})

	// 获取当前状态（上一 epoch 结算后的余额）
	state := node.waitState(epoch)
	// 创建临时余额副本，用于本 epoch 内的实时扣减
	tempBalance := make(map[int]int)
	for k, v := range state.Balance {
		tempBalance[k] = v
	}

	// Uniform pre-settlement
	if len(availableNodes) > 0 && tradingPhaseSecond > 0 {
		phaseDuration := time.Duration(tradingPhaseSecond) * time.Second
		gap := phaseDuration / time.Duration(len(availableNodes)+1)
		if gap <= 0 {
			gap = time.Millisecond
		}
		for idx, settlementNode := range availableNodes {
			delay := time.Duration(idx+1) * gap
			go func(n *Node, d time.Duration) {
				timer := time.NewTimer(d)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
					select {
					case <-ctx.Done():
						return
					case n.txpreChan <- SubmitRequest{Epoch: epoch, LeaderId: node.id}:
					}
				}
			}(settlementNode, delay)
		}
	}

	handleLeaderTx := func(tx txinfo) {
		if tx.Epoch != epoch {
			node.stashLeaderTx(epoch, tx)
			return
		}
		// 检查临时余额是否足够（确保不能使用本epoch内收到的转入）
		if tempBalance[tx.Sender] < tx.Amount {
			// 余额不足，丢弃该交易
			return
		}
		// 扣除临时余额
		tempBalance[tx.Sender] -= tx.Amount
		txSet2 = append(txSet2, tx)
	}

	for {
		select {
		case <-ctxTrade.Done():
			goto DRAIN
		case tx := <-node.txLeaderReceiverChan:
			handleLeaderTx(tx)
		case tx := <-node.txLeaderSenderChan:
			if tx.Epoch != epoch {
				node.stashLeaderTx(epoch, tx)
			}
		case <-node.txSigChan:
		}
	}

DRAIN:
	// Because the leader is deterministic now, the next epoch can start as soon as
	// the trading window ends. The current leader continues to drain and seal this
	// epoch in parallel with the next epoch's transaction generation.
	nextStart := TradeStart{Epoch: epoch + 1, LeaderId: nextLeaderAfterEpoch(epoch)}
	select {
	case makeTaskChan <- nextStart:
	default:
		makeTaskChan <- nextStart
	}

	startTime := time.Now()
	time.Sleep(500 * time.Millisecond)
	for {
		timeout := time.After(350 * time.Millisecond)
		select {
		case tx := <-node.txLeaderReceiverChan:
			handleLeaderTx(tx)
		case tx := <-node.txLeaderSenderChan:
			if tx.Epoch != epoch {
				node.stashLeaderTx(epoch, tx)
			}
		case <-node.txSigChan:
		case <-timeout:
			if len(node.txLeaderReceiverChan) == 0 && len(node.txLeaderSenderChan) == 0 {
				goto SEAL
			}
		case <-ctx.Done():
			goto SEAL
		}
	}

SEAL:
	duration := time.Since(startTime)
	fmt.Printf("DealTime %v\n", duration.Milliseconds())

	// 确保 state 未被其他goroutine修改，再次获取最新状态
	state = node.waitState(epoch)
	if state.LeaderId != node.id {
		// The rotating leader schedule should make this impossible unless an old or
		// inconsistent state was injected. Return instead of corrupting the chain.
		return
	}

	newState, finishCount := calculateNextState(state, txSet2, enrollmentSet, withdrawalSet)
	node.setState(newState)

	// The next leader must see the new state before it seals its own epoch.
	node.deliverNewStateDirect(newState.LeaderId, newState, epoch)

	// Other nodes can receive state asynchronously. This preserves pipeline
	// parallelism while keeping the next leader on the critical path safe.
	for nodeId := range nodesMap {
		if nodeId == node.id || nodeId == newState.LeaderId {
			continue
		}
		go node.sendNewState(context.TODO(), nodeId, newState, epoch)
	}

	printAndClearStat(epoch)

	epochDoneChan <- EpochResult{Epoch: epoch, FinishTask: finishCount}
}

type TxIdSig struct {
	Epoch  int
	TxId   int
	Sender int
}

func (node *Node) startTradingPhase(start TradeStart) {
	simulateNetworkDelay(0)
	node.tradingPhaseChan <- start
}

func (node *Node) deliverNewStateDirect(to int, newState State, consensusEpoch int) {
	bytes := modeledBytes(newState)
	simulateNetworkDelay(bytes)
	nodesMap[to].setState(newState)
	addConsensusStat(consensusEpoch, 1, bytes)
}

func (node *Node) sendNewState(ctx context.Context, to int, newState State, consensusEpoch int) {
	bytes := modeledBytes(newState)
	simulateNetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	case nodesMap[to].newStateChan <- newState:
		addConsensusStat(consensusEpoch, 1, bytes)
	default:
		// Avoid blocking forever if a receiver is busy. setState is guarded and
		// ignores stale epochs, so direct delivery is safe as a fallback.
		nodesMap[to].setState(newState)
		addConsensusStat(consensusEpoch, 1, bytes)
	}
}

func boundedCap(v int) int {
	if v < 1024 {
		return 1024
	}
	if v > 65536 {
		return 65536
	}
	return v
}

func createNode(id int, balance int) *Node {
	key, err := crypto.GenerateKey()
	if err != nil {
		fmt.Println("createNode error: ", err.Error())
		os.Exit(1)
	}

	nodeChanCap := boundedCap(targetTPS/numNode + 1024)
	leaderChanCap := boundedCap(targetTPS / 2)

	node := &Node{
		id:                   id,
		balance:              balance,
		priKey:               key,
		pubAddr:              crypto.PubkeyToAddress(key.PublicKey).Hex(),
		recvByEpoch:          make(map[int][]Tx),
		submitIdxEpoch:       make(map[int]int),
		submitMuByEpoch:      make(map[int]*sync.Mutex),
		leaderPending:        make(map[int][]txinfo),
		taskChans:            make(map[int]chan struct{}),
		txChan:               make(chan Tx, nodeChanCap),
		txReplyChan:          make(chan Tx, nodeChanCap),
		txLeaderSenderChan:   make(chan txinfo, leaderChanCap),
		txLeaderReceiverChan: make(chan txinfo, leaderChanCap),
		newStateChan:         make(chan State, 8),
		tradingPhaseChan:     make(chan TradeStart, 8),
		txpreChan:            make(chan SubmitRequest, 8),
		txSigChan:            make(chan string, leaderChanCap),
	}
	node.stateCond = sync.NewCond(&node.stateMu)
	return node
}

func prepareTaskChannelsAndLoad(start TradeStart, e int) {
	activeNodes := numNode - 1
	if activeNodes <= 0 {
		activeNodes = 1
	}
	tpsPerNode := targetTPS / activeNodes
	if tpsPerNode <= 0 {
		tpsPerNode = 1
	}

	for _, node := range nodesMap {
		ch := make(chan struct{}, boundedCap(tpsPerNode*2+1024))
		node.taskMu.Lock()
		node.taskChans[start.Epoch] = ch
		node.taskMu.Unlock()

		if node.id == start.LeaderId {
			close(ch)
			continue
		}

		go func(c chan struct{}) {
			interval := time.Duration(int(1000000.0/float64(tpsPerNode))) * time.Microsecond
			if interval <= 0 {
				interval = time.Microsecond
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			defer close(c)

			for i := 0; i < tpsPerNode*e; i++ {
				<-ticker.C
				c <- struct{}{}
			}
		}(ch)
	}
}

func Run(n, e int) {
	RunWithTarget(n, e)
}

func RunWithTarget(n, e int) {
	fmt.Println("Concurrency")

	numNode = n
	initBalance = 1000000
	tradingPhaseSecond = e
	point = 0.3
	targetTPS = 150000

	tps := 0
	counter := 0

	makeTaskChan = make(chan TradeStart, totalEpochToRun+2)
	epochDoneChan = make(chan EpochResult, totalEpochToRun+2)
	nodesMap = make(map[int]*Node)
	statsByEpoch = make(map[int]*Stat)
	atomic.StoreInt64(&finishedTask, 0)

	leaderId := leaderForEpoch(1)
	fmt.Println("initLeader: ", leaderId)

	initState := State{Epoch: 1, LeaderId: leaderId, Balance: make(map[int]int), Sig: make(map[int]string)}

	for i := 0; i < numNode; i++ {
		nodesMap[i] = createNode(i, initBalance)
		initState.Balance[i] = initBalance
	}

	for _, node := range nodesMap {
		go node.Run(initState)
	}

	epochStartTime := make(map[int]time.Time)
	startedEpochs := 0
	completedEpochs := 0

	startEpoch := func(start TradeStart) {
		if start.Epoch < 1 || start.Epoch > totalEpochToRun {
			return
		}
		if _, exists := epochStartTime[start.Epoch]; exists {
			return
		}
		epochStartTime[start.Epoch] = time.Now()
		prepareTaskChannelsAndLoad(start, e)
		for _, node := range nodesMap {
			go node.startTradingPhase(start)
		}
		startedEpochs++
	}

	startEpoch(TradeStart{Epoch: 1, LeaderId: leaderId})

	for completedEpochs < totalEpochToRun {
		select {
		case nextStart := <-makeTaskChan:
			startEpoch(nextStart)

		case result := <-epochDoneChan:
			completedEpochs++
			start := epochStartTime[result.Epoch]
			elapsed := time.Since(start).Seconds()
			if elapsed > 0 && result.FinishTask > 0 {
				middle := int(float64(result.FinishTask) / elapsed)
				fmt.Printf("tps: %d\n", middle)
				tps += middle
				counter++
			}
		}

		if startedEpochs >= totalEpochToRun && completedEpochs >= totalEpochToRun {
			break
		}
	}

	if counter > 0 {
		fmt.Printf("avg tps: %d\n", tps/counter)
	} else {
		fmt.Println("avg tps: 0")
	}
}

func prepareTaskChannelsAndFixedLoad(start TradeStart, counts []int) {
	for _, node := range nodesMap {
		count := 0
		if node.id >= 0 && node.id < len(counts) {
			count = counts[node.id]
		}
		ch := make(chan struct{}, benchload.ChannelCap(count))
		node.taskMu.Lock()
		node.taskChans[start.Epoch] = ch
		node.taskMu.Unlock()

		if node.id == start.LeaderId {
			close(ch)
			continue
		}
		if count <= 0 {
			continue
		}

		go func(c chan struct{}, n int) {
			benchload.FeedPaced(c, n, time.Duration(tradingPhaseSecond)*time.Second)
		}(ch, count)
	}
}

func RunWithDist(n, e int, distType string) {
	RunBenchmark(n, e, 35000, totalEpochToRun, distType, 1)
}

func RunBenchmark(n, e int, totalTxPerEpoch int, epochs int, distType string, seed int64) benchload.Result {
	fmt.Println("Concurrency benchmark", distType)

	numNode = n
	tradingPhaseSecond = e
	point = 0.3
	targetTPS = benchload.TargetCap(totalTxPerEpoch, numNode)
	initBalance = benchload.InitialBalance(totalTxPerEpoch, epochs)
	seed = benchload.NowSeed(seed)

	makeTaskChan = make(chan TradeStart, epochs+2)
	epochDoneChan = make(chan EpochResult, epochs+2)
	nodesMap = make(map[int]*Node)
	statsByEpoch = make(map[int]*Stat)
	atomic.StoreInt64(&finishedTask, 0)

	leaderId := leaderForEpoch(1)
	fmt.Println("initLeader: ", leaderId)

	initState := State{Epoch: 1, LeaderId: leaderId, Balance: make(map[int]int), Sig: make(map[int]string)}
	for i := 0; i < numNode; i++ {
		nodesMap[i] = createNode(i, initBalance)
		initState.Balance[i] = initBalance
	}
	for _, node := range nodesMap {
		go node.Run(initState)
	}

	epochStartTime := make(map[int]time.Time)
	startedEpochs := 0
	completedEpochs := 0
	benchEpochs := make([]benchload.EpochResult, 0, epochs)

	startEpoch := func(start TradeStart) {
		if start.Epoch < 1 || start.Epoch > epochs {
			return
		}
		if _, exists := epochStartTime[start.Epoch]; exists {
			return
		}
		counts := benchload.Allocate(totalTxPerEpoch, numNode, start.LeaderId, distType, seed+int64(start.Epoch))
		epochStartTime[start.Epoch] = time.Now()
		prepareTaskChannelsAndFixedLoad(start, counts)
		for _, node := range nodesMap {
			go node.startTradingPhase(start)
		}
		startedEpochs++
	}

	startEpoch(TradeStart{Epoch: 1, LeaderId: leaderId})
	for completedEpochs < epochs {
		select {
		case nextStart := <-makeTaskChan:
			startEpoch(nextStart)
		case result := <-epochDoneChan:
			completedEpochs++
			start := epochStartTime[result.Epoch]
			elapsed := time.Since(start).Seconds()
			if elapsed <= 0 {
				elapsed = float64(e)
			}
			leader := leaderForEpoch(result.Epoch)
			counts := benchload.Allocate(totalTxPerEpoch, numNode, leader, distType, seed+int64(result.Epoch))
			ep := benchload.EpochResult{
				Epoch:           result.Epoch,
				LeaderID:        leader,
				Offered:         totalTxPerEpoch,
				Finished:        int(result.FinishTask),
				DurationSeconds: elapsed,
				TPS:             float64(result.FinishTask) / elapsed,
				Counts:          counts,
			}
			benchEpochs = append(benchEpochs, ep)
			fmt.Printf("bench epoch=%d dist=%s offered=%d finished=%d tps=%.2f\n", ep.Epoch, distType, ep.Offered, ep.Finished, ep.TPS)
		}
	}
	_ = startedEpochs

	res := benchload.Aggregate("Concurrency", distType, n, e, totalTxPerEpoch, benchEpochs)
	fmt.Printf("bench avg tps: %.2f, avg finished: %.2f\n", res.AvgTPS, res.AvgFinished)
	return res
}
