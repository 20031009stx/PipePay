package PayHub

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"src/Utils"
	"src/benchload"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
)

var numNode int
var initBalance int

var nodesMap map[int]*Node

var finishedTask int
var benchDoneChan chan benchload.EpochResult
var makeTaskChan chan struct{}

var targetTPS int

var tradingPhaseSecond int

type Stat struct {
	tradingPhaseStartTime   time.Time
	tradingPhaseDuration    time.Duration
	consensusPhaseStartTime time.Time
	consensusPhaseDuration  time.Duration
	tradingPhaseMsgCount    int
	tradingPhaseDataSize    int
	consensusPhaseMsgCount  int
	consensusPhaseDataSize  int

	txCount    int64
	txLatency  []int64
	txDuration int64
}

var stat Stat

type Tx struct {
	Id          int
	Epoch       int
	Sender      int
	Receiver    int
	Amount      int
	LeaderSig   string
	SenderSig   string
	ReceiverSig string

	startTime time.Time
	duration  time.Duration
}

type Node struct {
	id      int
	balance int

	state  State
	leader Leader

	priKey  *ecdsa.PrivateKey
	pubAddr string

	txIdRequestChan chan TxIdRequest
	txIdReplyChan   chan TxIdRequest
	txRequestChan   chan Tx
	txReplyChan     chan Tx
	txLeaderChan    chan Tx

	newStateChan        chan State
	newStateReplyChan   chan StateSig
	newStateConfirmChan chan State

	tradingPhaseChan chan struct{}

	taskChan chan struct{}
}

type Leader struct {
	txSet         []Tx
	enrollmentSet map[int]int
	withdrawalSet []int
	txIdGenerator map[int]int
	// spendableBalance is the liquidity snapshot available during the current epoch.
	// It is initialized from the confirmed state at the beginning of the epoch and
	// only decreases when this epoch accepts outgoing payments. Incoming payments in
	// the current epoch are deliberately NOT added here; they are applied to the
	// confirmed state in calculateNextState and become spendable only in the next epoch.
	spendableBalance map[int]int
}

func (node *Node) cleanUp() {
	for i := len(node.txIdRequestChan); i > 0; i = len(node.txIdRequestChan) {
		<-node.txIdRequestChan
	}
	for i := len(node.txIdReplyChan); i > 0; i = len(node.txIdReplyChan) {
		<-node.txIdReplyChan
	}
	for i := len(node.txRequestChan); i > 0; i = len(node.txRequestChan) {
		<-node.txRequestChan
	}
	for i := len(node.txReplyChan); i > 0; i = len(node.txReplyChan) {
		<-node.txReplyChan
	}
	for i := len(node.txLeaderChan); i > 0; i = len(node.txLeaderChan) {
		<-node.txLeaderChan
	}
}

func (node *Node) Run(initState State) {
	node.state = initState
	leaderId := initState.LeaderId
	epoch := initState.Epoch
	for {
		node.cleanUp()
		ctx, _ := context.WithTimeout(context.Background(), time.Duration(tradingPhaseSecond)*time.Second)

		// leader election phase
		node.initLeader(ctx, leaderId, epoch)

		<-node.tradingPhaseChan

		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-node.taskChan:
					go func() {
						txStartTime := time.Now()
						txId, leaderSig, err := node.getTxId(ctx)
						if err != nil {
							return
						}
						node.senderTx(ctx, txId, leaderSig, txStartTime)
					}()
				}
			}
		}()

		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case txRequest := <-node.txRequestChan:
					go node.receiverTx(ctx, txRequest)
				}
			}
		}()

		// consensus phase
		newState := <-node.newStateChan

		stateSig := StateSig{
			Epoch:  newState.Epoch,
			NodeId: node.id,
			//Sig:    node.signNewState(newState),
			Sig: node.sign(newState),
		}
		node.sendNewStateReply(context.TODO(), node.state.LeaderId, stateSig)
		newStateConfirm := <-node.newStateConfirmChan

		node.state = newStateConfirm
		node.balance = newStateConfirm.Balance[node.id]
		leaderId = newStateConfirm.LeaderId
		epoch = newStateConfirm.Epoch
	}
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

func (node *Node) getRandomNode() int {
	keys := reflect.ValueOf(nodesMap).MapKeys()
	for {
		nodeId := keys[rand.Intn(len(nodesMap))].Interface().(int)
		if nodeId != node.id {
			return nodeId
		}
	}
	return 0
}

func (node *Node) getTxId(ctx context.Context) (int, string, error) {
	txIdRequest := TxIdRequest{
		nodeId:  node.id,
		num:     1,
		idList:  make([]int, 1),
		sigList: make([]string, 1),
	}
	go node.sendTxIdRequest(ctx, node.state.LeaderId, txIdRequest)
	select {
	case <-ctx.Done():
		return 0, "", errors.New("")

	case txIdReply := <-node.txIdReplyChan:
		return txIdReply.idList[0], txIdReply.sigList[0], nil
	}
}
func (node *Node) senderTx(ctx context.Context, txid int, leaderSig string, txStartTime time.Time) {
	tx := Tx{
		Id:        txid,
		Epoch:     node.state.Epoch,
		Sender:    node.id,
		Receiver:  node.getRandomNode(),
		Amount:    1,
		LeaderSig: leaderSig,
		startTime: txStartTime,
	}
	tx.SenderSig = node.sign(tx)

	go node.sendTxRequest(ctx, tx.Receiver, tx)
	select {
	case <-ctx.Done():
		return

	case txReply := <-node.txReplyChan:
		node.sendTxLeader(ctx, node.state.LeaderId, txReply)
	}
}

func (node *Node) receiverTx(ctx context.Context, tx Tx) {
	tx.ReceiverSig = node.sign(tx)
	node.sendTxReply(ctx, tx.Sender, tx)
}

func (node *Node) initLeader(ctx context.Context, leaderId int, epochId int) {
	if node.id != leaderId {
		return
	}
	node.leader.txSet = make([]Tx, 0)
	node.leader.enrollmentSet = make(map[int]int)
	node.leader.withdrawalSet = make([]int, 0)
	node.leader.txIdGenerator = make(map[int]int)
	node.leader.spendableBalance = make(map[int]int)
	for nodeId := range nodesMap {
		node.leader.txIdGenerator[nodeId] = 0
		node.leader.spendableBalance[nodeId] = node.state.Balance[nodeId]
	}
	go node.leaderCron(ctx)
	makeTaskChan <- struct{}{}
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

func printState(state State) {
	//fmt.Printf("Epoch: %v, LeaderId: %v, Balance: %v, Sig: %v\n",
	//	state.Epoch, state.LeaderId, state.Balance, state.Sig)
}

func calculateNextState(state State, txSet []Tx, enrollmentSet map[int]int, withdrawalSet []int) State {
	newState := State{
		Epoch:   state.Epoch + 1,
		Balance: make(map[int]int),
		Sig:     make(map[int]string),
	}
	for k, v := range state.Balance {
		newState.Balance[k] = v
	}
	for k, v := range enrollmentSet {
		newState.Balance[k] = v
	}
	txCounter := make(map[int]int)
	nextLeaderCounter := 0
	nextLeaderId := state.LeaderId
	finishedTask = len(txSet)
	fmt.Printf("Epoch: %v, leader %v, finishTask: %v\n", state.Epoch, state.LeaderId, finishedTask)
	for _, tx := range txSet {
		// PayHub rule: funds received in the current epoch are not spendable until
		// the next epoch. Therefore the epoch state transition starts from the
		// confirmed beginning-of-epoch balance, subtracts all accepted outgoing
		// payments, and only then credits receivers into the next confirmed state.
		newState.Balance[tx.Sender] -= tx.Amount
		newState.Balance[tx.Receiver] += tx.Amount

		txCounter[tx.Sender]++
		if txCounter[tx.Sender] > nextLeaderCounter {
			nextLeaderCounter = txCounter[tx.Sender]
			nextLeaderId = tx.Sender
		}
		txCounter[tx.Receiver]++
		if txCounter[tx.Receiver] > nextLeaderCounter {
			nextLeaderCounter = txCounter[tx.Receiver]
			nextLeaderId = tx.Receiver
		}
	}
	//fmt.Printf("calculateNextState txCounter: %v\n", txCounter)
	newState.LeaderId = nextLeaderId
	for _, nodeId := range withdrawalSet {
		delete(newState.Balance, nodeId)
	}
	return newState
}

func printAndClearStat(epoch int) {
	if epoch <= 0 || stat.tradingPhaseStartTime.IsZero() {
		stat.tradingPhaseMsgCount = 0
		stat.tradingPhaseDataSize = 0
		stat.consensusPhaseMsgCount = 0
		stat.consensusPhaseDataSize = 0
		stat.txCount = 0
		stat.txDuration = 0
		stat.txLatency = []int64{}
		return
	}
	fmt.Printf("\nepoch: %v\ntradingDuration: %v, consensusDuration: %v, timeEfficiency: %.2f\ntradingMsgCount: %v, tradingDataSize: %v\nconsensusMsgCount: %v, consensusDataSize: %v\nmsgEfficiency: %f, dataEfficiency: %f\ntxCount: %v, txLatency: %v, stdDev: %v\n",
		epoch,
		stat.tradingPhaseDuration, stat.consensusPhaseDuration,
		float64(stat.tradingPhaseDuration.Milliseconds())/float64(stat.tradingPhaseDuration.Milliseconds()+stat.consensusPhaseDuration.Milliseconds()),
		stat.tradingPhaseMsgCount, stat.tradingPhaseDataSize,
		stat.consensusPhaseMsgCount, stat.consensusPhaseDataSize,
		float64(stat.tradingPhaseMsgCount)/float64(stat.tradingPhaseMsgCount+stat.consensusPhaseMsgCount),
		float64(stat.tradingPhaseDataSize)/float64(stat.tradingPhaseDataSize+stat.consensusPhaseDataSize),
		//stat.txCount, float64(stat.txDuration)/float64(stat.txCount), 0,
		stat.txCount, Utils.Mean(stat.txLatency), Utils.StdDev(stat.txLatency),
	)
	stat.tradingPhaseMsgCount = 0
	stat.tradingPhaseDataSize = 0
	stat.consensusPhaseMsgCount = 0
	stat.consensusPhaseDataSize = 0
	stat.txCount = 0
	stat.txDuration = 0
	stat.txLatency = []int64{}
}

func (node *Node) leaderCron(ctx context.Context) {

	// 处理并展示上一个epoch的统计信息
	stat.consensusPhaseDuration = time.Since(stat.consensusPhaseStartTime)
	printAndClearStat(node.state.Epoch - 1)

	// 开始本周期
	stat.tradingPhaseStartTime = time.Now()

	for _, n := range nodesMap {
		go n.startTradingPhase()
	}

	for {
		select {
		case <-ctx.Done():
			cctx, _ := context.WithTimeout(context.TODO(), time.Duration(tradingPhaseSecond/10+10)*time.Second)
			node.leaderConsensusPhase(cctx)
			return
		case txIdRequest := <-node.txIdRequestChan:
			// Only use the beginning-of-epoch spendable balance. Incoming funds from
			// this epoch are not available for new payments until the next epoch.
			if node.leader.spendableBalance[txIdRequest.nodeId] < txIdRequest.num {
				continue
			}
			for i := 0; i < txIdRequest.num; i++ {
				txId := node.leader.txIdGenerator[txIdRequest.nodeId]
				node.leader.txIdGenerator[txIdRequest.nodeId]++
				txIdRequest.idList[i] = txId
				txIdRequest.sigList[i] = node.signTxid(txIdRequest.nodeId, txId)
			}
			go node.sendTxIdReply(ctx, txIdRequest.nodeId, txIdRequest)
		case tx := <-node.txLeaderChan:
			if tx.Epoch == node.state.Epoch {
				// Final acceptance also checks the same epoch-local liquidity. This prevents
				// a sender from spending money received earlier in the same epoch.
				if node.leader.spendableBalance[tx.Sender] < tx.Amount {
					continue
				}
				node.leader.spendableBalance[tx.Sender] -= tx.Amount

				tx.duration = time.Since(tx.startTime)
				stat.txCount++
				stat.txLatency = append(stat.txLatency, tx.duration.Milliseconds())
				stat.txDuration += tx.duration.Milliseconds()
				node.leader.txSet = append(node.leader.txSet, tx)
			} else {
				fmt.Printf("leader %v phase %v, discarding tx from Epoch %v\n", node.id, node.state.Epoch, tx.Epoch)
			}
		}
	}
}

func emitBenchmarkDone(epoch int, leaderID int, finished int) {
	if benchDoneChan == nil {
		return
	}
	duration := time.Since(stat.tradingPhaseStartTime)
	if duration <= 0 {
		duration = time.Duration(tradingPhaseSecond) * time.Second
	}
	seconds := duration.Seconds()
	benchDoneChan <- benchload.EpochResult{
		Epoch:           epoch,
		LeaderID:        leaderID,
		Finished:        finished,
		DurationSeconds: seconds,
		TPS:             float64(finished) / seconds,
	}
}

func (node *Node) leaderConsensusPhase(cctx context.Context) {

	stat.tradingPhaseDuration = time.Since(stat.tradingPhaseStartTime)
	stat.consensusPhaseStartTime = time.Now()

	for i := len(node.txLeaderChan); i > 0; i = len(node.txLeaderChan) {
		<-node.txLeaderChan
	}

	newState := calculateNextState(node.state, node.leader.txSet,
		node.leader.enrollmentSet, node.leader.withdrawalSet)

	for nodeId := range nodesMap {
		go node.sendNewState(context.TODO(), nodeId, newState)
	}

	for i := 0; i < numNode; i++ {
		select {
		case stateSig := <-node.newStateReplyChan:
			newState.Sig[stateSig.NodeId] = stateSig.Sig
		case <-cctx.Done():
			fmt.Printf("Consensus phase timeout\n")
			for nodeId := range nodesMap {
				go node.sendNewStateConfirm(context.TODO(), nodeId, newState)
			}
			emitBenchmarkDone(node.state.Epoch, node.state.LeaderId, len(node.leader.txSet))
			return
		}
	}
	for nodeId := range nodesMap {
		go node.sendNewStateConfirm(context.TODO(), nodeId, newState)
	}
	printState(newState)
	emitBenchmarkDone(node.state.Epoch, node.state.LeaderId, len(node.leader.txSet))
}

type TxIdSig struct {
	Epoch  int
	TxId   int
	Sender int
}

func (node *Node) signTxid(sender int, txid int) string {
	txIdSig := TxIdSig{Epoch: node.state.Epoch, TxId: txid, Sender: sender}
	return node.sign(txIdSig)
}

func (node *Node) startTradingPhase() {
	Utils.NetworkDelay(0)
	node.tradingPhaseChan <- struct{}{}
}

type TxIdRequest struct {
	nodeId  int
	num     int
	idList  []int
	sigList []string
}

func (node *Node) sendTxIdRequest(ctx context.Context, to int, txIdRequest TxIdRequest) {
	bytes := Utils.CountBytes(txIdRequest)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendTxIdRequest %v\n", node.id, node.state.Epoch, txIdRequest)
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txIdRequestChan <- txIdRequest
	}
}

func (node *Node) sendTxIdReply(ctx context.Context, to int, txIdRequest TxIdRequest) {
	bytes := Utils.CountBytes(txIdRequest)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendTxIdReply %v\n", node.id, node.state.Epoch, txIdRequest)
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txIdReplyChan <- txIdRequest
	}
}

func (node *Node) sendTxRequest(ctx context.Context, to int, tx Tx) {
	bytes := Utils.CountBytes(tx)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendTxRequest %v\n", node.id, node.state.Epoch, tx)
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txRequestChan <- tx
	}
}

func (node *Node) sendTxReply(ctx context.Context, to int, tx Tx) {
	bytes := Utils.CountBytes(tx)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendTxReply %v\n", node.id, node.state.Epoch, tx)
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txReplyChan <- tx
	}
}

func (node *Node) sendTxLeader(ctx context.Context, to int, tx Tx) {
	bytes := Utils.CountBytes(tx)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendTxLeader %v\n", node.id, node.state.Epoch, tx)
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txLeaderChan <- tx
	}
}

func (node *Node) sendNewState(ctx context.Context, to int, newState State) {
	bytes := Utils.CountBytes(newState)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendNewState %v\n", node.id, node.state.Epoch, newState)
		stat.consensusPhaseMsgCount++
		stat.consensusPhaseDataSize += bytes
		nodesMap[to].newStateChan <- newState
	}
}

func (node *Node) sendNewStateReply(ctx context.Context, to int, stateSig StateSig) {
	bytes := Utils.CountBytes(stateSig)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendNewStateReply %v\n", node.id, node.state.Epoch, stateSig)
		stat.consensusPhaseMsgCount++
		stat.consensusPhaseDataSize += bytes
		nodesMap[to].newStateReplyChan <- stateSig
	}
}

func (node *Node) sendNewStateConfirm(ctx context.Context, to int, newStateConfirm State) {
	bytes := Utils.CountBytes(newStateConfirm)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendNewStateConfirm %v\n", node.id, node.state.Epoch, newStateConfirm)
		stat.consensusPhaseMsgCount++
		stat.consensusPhaseDataSize += bytes
		nodesMap[to].newStateConfirmChan <- newStateConfirm
	}
}

func createNode(id int, balance int) *Node {
	key, err := crypto.GenerateKey()
	if err != nil {
		fmt.Println("createNode error: ", err.Error())
		os.Exit(1)
	}
	return &Node{
		id:                  id,
		balance:             balance,
		priKey:              key,
		pubAddr:             crypto.PubkeyToAddress(key.PublicKey).Hex(),
		txIdRequestChan:     make(chan TxIdRequest, targetTPS),
		txIdReplyChan:       make(chan TxIdRequest, targetTPS),
		txRequestChan:       make(chan Tx, targetTPS),
		txReplyChan:         make(chan Tx, targetTPS),
		txLeaderChan:        make(chan Tx, targetTPS),
		newStateChan:        make(chan State, 1),
		newStateReplyChan:   make(chan StateSig, numNode),
		newStateConfirmChan: make(chan State, 1),
		tradingPhaseChan:    make(chan struct{}, 1),
	}
}

func Run(n, e int) {
	fmt.Println("Garou")

	numNode = n
	initBalance = 100
	tradingPhaseSecond = e

	tps := 0
	counter := 0

	targetTPS = 8000
	tpsPerNode := targetTPS / (numNode - 1)

	makeTaskChan = make(chan struct{}, 1)
	nodesMap = make(map[int]*Node)

	leaderId := rand.Intn(numNode)
	fmt.Println("initLeader: ", leaderId)

	initState := State{Epoch: 1, LeaderId: leaderId, Balance: make(map[int]int)}

	for i := 0; i < numNode; i++ {
		nodesMap[i] = createNode(i, initBalance)
		initState.Balance[i] = initBalance
	}

	for _, node := range nodesMap {
		go node.Run(initState)
	}

	for i := 0; i < 10; i++ {
		startTime := time.Now()
		for _, node := range nodesMap {
			node.taskChan = make(chan struct{}, targetTPS)
			go func(node *Node) {
				ticker := time.NewTicker(time.Duration(int(1000.0/float64(tpsPerNode))) * time.Millisecond)
				for i := 0; i < tpsPerNode*e; i++ {
					<-ticker.C
					node.taskChan <- struct{}{}
				}
			}(node)
		}
		<-makeTaskChan

		if int(float64(finishedTask)/float64(time.Since(startTime).Seconds())) > 0 {
			fmt.Printf("tps: %d\n", int(float64(finishedTask)/float64(time.Since(startTime).Seconds())))
			tps += int(float64(finishedTask) / float64(time.Since(startTime).Seconds()))
			counter++
		}
	}
	fmt.Printf("avg tps: %d\n", tps/counter)
}

func prepareBenchmarkTaskChans(counts []int) {
	for id, node := range nodesMap {
		count := 0
		if id >= 0 && id < len(counts) {
			count = counts[id]
		}
		node.taskChan = make(chan struct{}, benchload.ChannelCap(count))
		go benchload.FeedPaced(node.taskChan, count, time.Duration(tradingPhaseSecond)*time.Second)
	}
}

func RunBenchmark(n, e int, totalTxPerEpoch int, epochs int, distType string, seed int64) benchload.Result {
	fmt.Println("PayHub benchmark", distType)

	numNode = n
	tradingPhaseSecond = e
	targetTPS = benchload.TargetCap(totalTxPerEpoch, numNode)
	initBalance = benchload.InitialBalance(totalTxPerEpoch, epochs)
	seed = benchload.NowSeed(seed)

	benchDoneChan = make(chan benchload.EpochResult, epochs+2)
	makeTaskChan = make(chan struct{}, 1)
	nodesMap = make(map[int]*Node)
	stat = Stat{}

	leaderId := rand.Intn(numNode)
	fmt.Println("initLeader: ", leaderId)

	initState := State{Epoch: 1, LeaderId: leaderId, Balance: make(map[int]int)}
	for i := 0; i < numNode; i++ {
		nodesMap[i] = createNode(i, initBalance)
		initState.Balance[i] = initBalance
	}
	for _, node := range nodesMap {
		go node.Run(initState)
	}

	benchEpochs := make([]benchload.EpochResult, 0, epochs)
	for epoch := 1; epoch <= epochs; epoch++ {
		counts := benchload.Allocate(totalTxPerEpoch, numNode, -1, distType, seed+int64(epoch))
		prepareBenchmarkTaskChans(counts)

		<-makeTaskChan
		ep := <-benchDoneChan
		if ep.DurationSeconds <= 0 {
			ep.DurationSeconds = float64(e)
			ep.TPS = float64(ep.Finished) / ep.DurationSeconds
		}
		ep.Offered = totalTxPerEpoch
		ep.Counts = counts
		if ep.Epoch <= 0 {
			ep.Epoch = epoch
		}
		benchEpochs = append(benchEpochs, ep)
		fmt.Printf("bench epoch=%d dist=%s offered=%d finished=%d tps=%.2f\n", ep.Epoch, distType, ep.Offered, ep.Finished, ep.TPS)
	}

	res := benchload.Aggregate("PayHub", distType, n, e, totalTxPerEpoch, benchEpochs)
	fmt.Printf("bench avg tps: %.2f, avg finished: %.2f\n", res.AvgTPS, res.AvgFinished)
	return res
}
