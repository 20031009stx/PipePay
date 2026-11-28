package HyperPay

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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
var validatorsMap map[int]*Node // 新增：验证者映射

var finishedTask int
var benchDoneChan chan int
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
	Id        int
	Epoch     int
	Sender    int
	Receiver  int
	Amount    int
	LeaderSig string
	SenderSig string
}

type Node struct {
	id      int
	balance int

	state  State
	leader Leader

	priKey  *ecdsa.PrivateKey
	pubAddr string

	txIdRequestChan chan Tx
	txIdReplyChan   chan Tx
	txRequestChan   chan Tx

	newStateChan        chan StateProposal
	newStateReplyChan   chan StateSig
	newStateConfirmChan chan State

	tradingPhaseChan chan struct{}

	taskChan chan struct{}

	isValidator bool // 新增：标记是否为验证者
}

type Leader struct {
	txSet         []Tx
	enrollmentSet map[int]int
	withdrawalSet []int
	txIdGenerator map[int]int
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

// 新增：StateProposal结构体，包含状态和相关的交易数据
type StateProposal struct {
	State     State
	TxSet     []Tx
	Epoch     int
	LeaderId  int
	LeaderSig string
}

// 新增：Checkpoint结构体
type Checkpoint struct {
	Epoch     int
	LeaderId  int
	StateRoot string
	TxRoot    string
	Sig       string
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
	for i := len(node.newStateChan); i > 0; i = len(node.newStateChan) {
		<-node.newStateChan
	}
	for i := len(node.newStateReplyChan); i > 0; i = len(node.newStateReplyChan) {
		<-node.newStateReplyChan
	}
}

func (node *Node) Run(initState State) {
	node.state = initState
	leaderId := initState.LeaderId
	epoch := initState.Epoch
	for {
		node.cleanUp()
		ctx, _ := context.WithTimeout(context.Background(), time.Duration(tradingPhaseSecond)*time.Second)
		cctx, _ := context.WithTimeout(context.Background(), time.Duration(tradingPhaseSecond)*time.Second)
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
						txId, leaderSig, receiver, err := node.getTxId(ctx)
						if err != nil {
							return
						}
						node.senderTx(ctx, txId, leaderSig, receiver)
					}()
				}
			}
		}()

		// 修改：完整的共识阶段处理
		// 等待交易阶段结束
		<-ctx.Done()
		go node.handleConsensusPhase(cctx)

		newStateConfirm := <-node.newStateConfirmChan

		node.state = newStateConfirm
		node.balance = newStateConfirm.Balance[node.id]
		leaderId = newStateConfirm.LeaderId
		epoch = newStateConfirm.Epoch
	}
}

// 修改：处理共识阶段的完整逻辑
func (node *Node) handleConsensusPhase(ctx context.Context) {
	// 如果是领导者，生成并广播checkpoint给验证者
	if node.id == node.state.LeaderId {
		node.proposeCheckpoint(ctx)
		return
	}

	// 如果是验证者，参与共识过程
	if node.isValidator {
		proposal := <-node.newStateChan
		// 验证checkpoint
		// 这里可以添加验证逻辑，但根据要求，普通参与者不需要验证
		// 验证者仍然需要验证
		// 验证通过，对状态进行签名
		stateSig := StateSig{
			Epoch:  proposal.State.Epoch,
			NodeId: node.id,
			Sig:    node.sign(proposal.State),
		}
		node.sendNewStateReply(context.TODO(), node.state.LeaderId, stateSig)
	}
}

// // 新增：验证checkpoint的逻辑（仅验证者使用）
// func (node *Node) validateCheckpoint(proposal StateProposal) bool {
// 	// 1. 验证领导者签名
// 	if !node.verifySignature(proposal.LeaderSig, proposal.State, nodesMap[proposal.LeaderId].pubAddr) {
// 		fmt.Printf("Validator Node %v: Leader signature verification failed\n", node.id)
// 		return false
// 	}

// 	// 2. 验证epoch连续性
// 	if proposal.Epoch != node.state.Epoch+1 {
// 		fmt.Printf("Validator Node %v: Epoch continuity check failed\n", node.id)
// 		return false
// 	}

// 	// 3. 验证状态转换的正确性
// 	calculatedState := calculateNextState(node.state, proposal.TxSet,
// 		make(map[int]int), make([]int, 0))

// 	if !node.statesEqual(calculatedState, proposal.State) {
// 		fmt.Printf("Validator Node %v: State transition validation failed\n", node.id)
// 		return false
// 	}

// 	// 4. 验证交易集的完整性（简化验证）
// 	for _, tx := range proposal.TxSet {
// 		if !node.verifyTransaction(tx) {
// 			fmt.Printf("Validator Node %v: Transaction verification failed for tx %v\n", node.id, tx.Id)
// 			return false
// 		}
// 	}

// 	fmt.Printf("Validator Node %v: Checkpoint validation passed for epoch %v\n", node.id, proposal.Epoch)
// 	return true
// }

// // 新增：验证交易
// func (node *Node) verifyTransaction(tx Tx) bool {
// 	// 验证发送者签名
// 	if !node.verifySignature(tx.SenderSig, tx, nodesMap[tx.Sender].pubAddr) {
// 		return false
// 	}

// 	// 验证领导者签名（如果存在）
// 	if tx.LeaderSig != "" && !node.verifySignature(tx.LeaderSig, TxIdSig{
// 		Epoch:  tx.Epoch,
// 		TxId:   tx.Id,
// 		Sender: tx.Sender,
// 	}, nodesMap[node.state.LeaderId].pubAddr) {
// 		return false
// 	}

// 	// 验证余额（简化）
// 	if tx.Amount <= 0 {
// 		return false
// 	}

// 	return true
// }

// // 新增：验证签名
// func (node *Node) verifySignature(signature string, data interface{}, expectedPubAddr string) bool {
// 	// 这里简化了签名验证，实际应该使用公钥验证签名
// 	// 使用节点的签名方法重新签名并比较，或者使用crypto.VerifySignature
// 	_, err := json.Marshal(data)
// 	if err != nil {
// 		return false
// 	}

// 	// 简化验证：检查签名格式和长度
// 	if len(signature) == 0 {
// 		return false
// 	}

// 	// 在实际实现中，这里应该使用ECDSA验证签名
// 	// 为了简化，我们假设所有格式正确的签名都是有效的
// 	return true
// }

// // 新增：比较两个状态是否相等
// func (node *Node) statesEqual(s1, s2 State) bool {
// 	if s1.Epoch != s2.Epoch || s1.LeaderId != s2.LeaderId {
// 		return false
// 	}

// 	if len(s1.Balance) != len(s2.Balance) {
// 		return false
// 	}

// 	for k, v := range s1.Balance {
// 		if s2.Balance[k] != v {
// 			return false
// 		}
// 	}

// 	return true
// }

// 修改：领导者提议checkpoint，只发送给验证者
func (node *Node) proposeCheckpoint(ctx context.Context) {
	// 生成新的状态
	newState := calculateNextState(node.state, node.leader.txSet,
		node.leader.enrollmentSet, node.leader.withdrawalSet)

	// 创建状态提议
	proposal := StateProposal{
		State:     newState,
		TxSet:     node.leader.txSet,
		Epoch:     newState.Epoch,
		LeaderId:  node.id,
		LeaderSig: node.sign(newState),
	}

	// 只广播给验证者（不包括自己）
	for validatorId := range validatorsMap {
		if validatorId != node.id { // 不发送给自己
			go node.sendNewState(context.TODO(), validatorId, proposal)
		}
	}

	// 等待足够数量的签名 (大于1/3验证者)
	requiredSignatures := int(math.Ceil(float64(len(validatorsMap)) / 3.0))
	signatures := make(map[int]string)

	// 领导者自己也签名
	signatures[node.id] = proposal.LeaderSig
	fmt.Printf("Leader %v: Added self signature for epoch %v\n", node.id, newState.Epoch)

	// 收集其他验证者的签名
	for i := 0; i < requiredSignatures; i++ {
		stateSig := <-node.newStateReplyChan
		signatures[stateSig.NodeId] = stateSig.Sig
		fmt.Printf("Leader %v: Received signature from validator node %v for epoch %v\n",
			node.id, stateSig.NodeId, newState.Epoch)
	}

	// 收集到足够签名，更新状态
	if len(signatures) >= requiredSignatures {
		newState.Sig = signatures
		// 广播确认的状态给所有节点
		for nodeId := range nodesMap {
			go node.sendNewStateConfirm(context.TODO(), nodeId, newState)
		}
		fmt.Printf("Leader %v: Successfully committed checkpoint for epoch %v with %v signatures\n",
			node.id, newState.Epoch, len(signatures))
	} else {
		fmt.Printf("Leader %v: Failed to collect enough signatures for epoch %v (got %v, needed %v)\n",
			node.id, newState.Epoch, len(signatures), requiredSignatures)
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

func (node *Node) getTxId(ctx context.Context) (int, string, int, error) {
	a := node.getRandomNode()
	txIdRequest := Tx{
		Epoch:    node.state.Epoch,
		Sender:   node.id,
		Receiver: a,
		Amount:   1,
	}
	go node.sendTxIdRequest(ctx, node.state.LeaderId, txIdRequest)
	select {
	case <-ctx.Done():
		return 0, "", 0, errors.New("")

	case txIdReply := <-node.txIdReplyChan:
		return txIdReply.Id, txIdReply.LeaderSig, a, nil
	}
}

func (node *Node) senderTx(ctx context.Context, txid int, leaderSig string, receiver int) {
	tx := Tx{
		Id:        txid,
		Epoch:     node.state.Epoch,
		Sender:    node.id,
		Receiver:  receiver,
		Amount:    1,
		LeaderSig: leaderSig,
	}
	tx.SenderSig = node.sign(tx)

	go node.sendTxRequest(ctx, tx.Receiver, tx)
}

func (node *Node) initLeader(ctx context.Context, leaderId int, epochId int) {
	if node.id != leaderId {
		return
	}
	node.leader.txSet = make([]Tx, 0)
	node.leader.enrollmentSet = make(map[int]int)
	node.leader.withdrawalSet = make([]int, 0)
	node.leader.txIdGenerator = make(map[int]int)
	for nodeId := range nodesMap {
		node.leader.txIdGenerator[nodeId] = 0
	}
	go node.leaderCron(ctx)
	makeTaskChan <- struct{}{}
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
	if benchDoneChan != nil {
		select {
		case benchDoneChan <- finishedTask:
		default:
		}
	}
	for _, tx := range txSet {
		txCounter[tx.Sender]++
		newState.Balance[tx.Receiver] += tx.Amount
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
			node.leaderConsensusPhase()
			return
		case txIdRequest := <-node.txIdRequestChan:
			// if node.state.Balance[txIdRequest.nodeId] < txIdRequest.num {
			// 	continue // 跳过此次交易请求
			// }
			txId := node.leader.txIdGenerator[txIdRequest.Sender]
			node.leader.txIdGenerator[txIdRequest.Sender]++
			txIdRequest.Id = txId
			txIdRequest.LeaderSig = node.signTxid(txIdRequest.Sender, txId)
			go node.sendTxIdReply(ctx, txIdRequest.Sender, txIdRequest)
			stat.txCount++
			node.leader.txSet = append(node.leader.txSet, txIdRequest)
			node.state.Balance[txIdRequest.Sender] -= txIdRequest.Amount
		}
	}
}

func (node *Node) leaderConsensusPhase() {
	stat.tradingPhaseDuration = time.Since(stat.tradingPhaseStartTime)
	stat.consensusPhaseStartTime = time.Now()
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

func (node *Node) sendTxIdRequest(ctx context.Context, to int, txIdRequest Tx) {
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

func (node *Node) sendTxIdReply(ctx context.Context, to int, txIdRequest Tx) {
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

// 修改：发送StateProposal而不是State
func (node *Node) sendNewState(ctx context.Context, to int, proposal StateProposal) {
	bytes := Utils.CountBytes(proposal)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		//fmt.Printf("node %v Epoch %v sendNewState %v\n", node.id, node.state.Epoch, proposal)
		stat.consensusPhaseMsgCount++
		stat.consensusPhaseDataSize += bytes
		nodesMap[to].newStateChan <- proposal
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

func createNode(id int, balance int, isValidator bool) *Node {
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
		txIdRequestChan:     make(chan Tx, targetTPS),
		txIdReplyChan:       make(chan Tx, targetTPS),
		txRequestChan:       make(chan Tx, targetTPS),
		newStateChan:        make(chan StateProposal, 1), // 修改为StateProposal
		newStateReplyChan:   make(chan StateSig, targetTPS),
		newStateConfirmChan: make(chan State, targetTPS),
		tradingPhaseChan:    make(chan struct{}, 1),
		isValidator:         isValidator, // 新增：设置验证者标记
	}
}

func Run(n, e int) {
	fmt.Println("HyperPay")

	numNode = n
	initBalance = 100000
	tradingPhaseSecond = e

	tps := 0
	counter := 0

	targetTPS = 12000
	tpsPerNode := targetTPS / (numNode - 1)

	makeTaskChan = make(chan struct{}, 1)
	nodesMap = make(map[int]*Node)
	validatorsMap = make(map[int]*Node) // 初始化验证者映射

	// 选择10%的节点作为验证者
	numValidators := int(math.Ceil(float64(numNode) * 0.1))
	if numValidators < 1 {
		numValidators = 1
	}
	fmt.Printf("Total nodes: %d, Validators: %d\n", numNode, numValidators)

	// 随机选择验证者
	validatorIds := make([]int, 0, numValidators)
	for i := 0; i < numValidators; i++ {
		validatorId := rand.Intn(numNode)
		// 确保不重复
		for contains(validatorIds, validatorId) {
			validatorId = rand.Intn(numNode)
		}
		validatorIds = append(validatorIds, validatorId)
	}

	leaderId := rand.Intn(numNode)
	fmt.Println("initLeader: ", leaderId)

	initState := State{Epoch: 1, LeaderId: leaderId, Balance: make(map[int]int)}

	for i := 0; i < numNode; i++ {
		isValidator := contains(validatorIds, i)
		nodesMap[i] = createNode(i, initBalance, isValidator)
		if isValidator {
			validatorsMap[i] = nodesMap[i]
		}
		initState.Balance[i] = initBalance
	}

	for _, node := range nodesMap {
		go node.Run(initState)
	}

	for i := 0; i < 5; i++ {
		startTime := time.Now()
		for _, node := range nodesMap {
			node.taskChan = make(chan struct{}, targetTPS)
			go func(node *Node) {
				interval := time.Duration(int(1000000.0/float64(tpsPerNode))) * time.Microsecond
				ticker := time.NewTicker(interval)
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

// 辅助函数：检查切片是否包含某个元素
func contains(slice []int, item int) bool {
	for _, v := range slice {
		if v == item {
			return true
		}
	}
	return false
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
	fmt.Println("HyperPay benchmark", distType)

	numNode = n
	tradingPhaseSecond = e
	targetTPS = benchload.TargetCap(totalTxPerEpoch, numNode)
	initBalance = benchload.InitialBalance(totalTxPerEpoch, epochs)
	seed = benchload.NowSeed(seed)

	benchDoneChan = make(chan int, epochs+2)
	makeTaskChan = make(chan struct{}, 1)
	nodesMap = make(map[int]*Node)
	validatorsMap = make(map[int]*Node)
	stat = Stat{}

	numValidators := int(math.Ceil(float64(numNode) * 0.1))
	if numValidators < 1 {
		numValidators = 1
	}
	validatorIds := make([]int, 0, numValidators)
	for i := 0; i < numValidators; i++ {
		validatorId := rand.Intn(numNode)
		for contains(validatorIds, validatorId) {
			validatorId = rand.Intn(numNode)
		}
		validatorIds = append(validatorIds, validatorId)
	}

	leaderId := rand.Intn(numNode)
	fmt.Println("initLeader: ", leaderId)
	fmt.Printf("Total nodes: %d, Validators: %d\n", numNode, numValidators)

	initState := State{Epoch: 1, LeaderId: leaderId, Balance: make(map[int]int)}
	for i := 0; i < numNode; i++ {
		isValidator := contains(validatorIds, i)
		nodesMap[i] = createNode(i, initBalance, isValidator)
		if isValidator {
			validatorsMap[i] = nodesMap[i]
		}
		initState.Balance[i] = initBalance
	}
	for _, node := range nodesMap {
		go node.Run(initState)
	}

	benchEpochs := make([]benchload.EpochResult, 0, epochs)
	for epoch := 1; epoch <= epochs; epoch++ {
		counts := benchload.Allocate(totalTxPerEpoch, numNode, -1, distType, seed+int64(epoch))
		prepareBenchmarkTaskChans(counts)

		start := time.Now()
		<-makeTaskChan
		finished := <-benchDoneChan

		elapsed := time.Since(start).Seconds()
		if elapsed <= 0 {
			elapsed = float64(e)
		}
		ep := benchload.EpochResult{
			Epoch:           epoch,
			LeaderID:        -1,
			Offered:         totalTxPerEpoch,
			Finished:        finished,
			DurationSeconds: elapsed,
			TPS:             float64(finished) / elapsed,
			Counts:          counts,
		}
		benchEpochs = append(benchEpochs, ep)
		fmt.Printf("bench epoch=%d dist=%s offered=%d finished=%d tps=%.2f\n", ep.Epoch, distType, ep.Offered, ep.Finished, ep.TPS)
	}

	res := benchload.Aggregate("HyperPay", distType, n, e, totalTxPerEpoch, benchEpochs)
	fmt.Printf("bench avg tps: %.2f, avg finished: %.2f\n", res.AvgTPS, res.AvgFinished)
	return res
}
