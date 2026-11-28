package Ermpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"src/Utils"
	"src/benchload"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/crypto"
)

var numNode int
var initBalance int

var nodesMap map[int]*Node

var finishedTask int
var benchDoneChan chan int
var makeTaskChan chan struct{}

var targetTPS int

var tradingPhaseSecond int

type Stat struct {
	tradingPhaseStartTime time.Time
	tradingPhaseDuration  time.Duration
	tradingPhaseMsgCount  int
	tradingPhaseDataSize  int

	txCount    int64
	txDuration int64

	senderDelayNs   int64 // sender 总延迟（纳秒）
	senderCount     int64 // sender 交易数量
	receiverDelayNs int64 // receiver 总延迟（纳秒）
	receiverCount   int64 // receiver 交易数量
}

var stat Stat

type Tx struct {
	txinformation *txInform
	LeaderSig     string
	SenderSig     string
	ReceiverSig   string

	startTime     time.Time
	RecvStartTime time.Time // receiver 收到 leader 请求的时刻
	duration      time.Duration
}

type txInform struct {
	Id       int
	Epoch    int
	Sender   int
	Receiver int
	Amount   int
}

type Checklist struct {
	LeaderId int
	Balance  map[int]int
	nodeId   int
}

type Node struct {
	id           int
	balance      int
	conditions   bool
	leaderrights bool
	state        State
	leader       Leader

	computePower float64

	pubkey  ecdsa.PublicKey
	priKey  *ecdsa.PrivateKey
	pubAddr string

	txIdRequestChan     chan Tx
	txIdReplyChan       chan Tx
	txReplyChan         chan Tx
	txLeaderChan        chan Tx
	txReceiverFinalChan chan Tx // 新增：leader 发给 receiver 的最终交易
	checkChan           chan Checklist
	checkReplyChan      chan Checklist

	endChan chan State

	tradingPhaseChan chan struct{}

	taskChan chan struct{}
}

type Leader struct {
	txSet         []Tx
	enrollmentSet map[int]int
	withdrawalSet []int
	txIdGenerator map[int]int
	pendingTxs    map[int]Tx // 存储已分配ID但未收到receiver签名的交易
	nextTxId      int        // 全局交易ID计数器
}

func (node *Node) cleanUp() {
	for i := len(node.txIdRequestChan); i > 0; i = len(node.txIdRequestChan) {
		<-node.txIdRequestChan
	}
	for i := len(node.txIdReplyChan); i > 0; i = len(node.txIdReplyChan) {
		<-node.txIdReplyChan
	}
	for i := len(node.txReplyChan); i > 0; i = len(node.txReplyChan) {
		<-node.txReplyChan
	}
	for i := len(node.txLeaderChan); i > 0; i = len(node.txLeaderChan) {
		<-node.txLeaderChan
	}
	for i := len(node.txReceiverFinalChan); i > 0; i = len(node.txReceiverFinalChan) { // 新增清空
		<-node.txReceiverFinalChan
	}
	for i := range nodesMap {
		node.leaderrights = true
		nodesMap[i].conditions = true
	}
}

func (node *Node) Run(initState State) {
	node.state = initState
	leaderId := initState.LeaderId

	for {
		node.cleanUp()
		ctx, _ := context.WithTimeout(context.Background(), time.Duration(tradingPhaseSecond)*time.Second)
		// leader election phase
		node.initLeader(ctx, leaderId)

		// Wait for trading phase signal
		<-node.tradingPhaseChan

		// 启动常驻goroutine
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-node.taskChan:
					go func() {
						txStartTime := time.Now()
						node.getTxId(ctx, txStartTime)
					}()
				}
			}
		}()

		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case check := <-node.checkChan:
					check.Balance = node.state.Balance
					nodesMap[leaderId].checkReplyChan <- check
				}
			}
		}()

		// 作为receiver：监听leader发来的请求
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case txReq := <-node.txIdReplyChan:
					go node.receiverTx(ctx, txReq)
				}
			}
		}()

		// 作为sender：监听leader发来的最终交易
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case finalTx := <-node.txLeaderChan:
					go node.handleFinalTx(ctx, finalTx)
				}
			}
		}()

		// 新增：作为receiver：监听leader发来的最终确认
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case finalTx := <-node.txReceiverFinalChan:
					go node.handleFinalTxForReceiver(ctx, finalTx)
				}
			}
		}()

	OuterLoop:
		for {
			select {
			case endmsg := <-node.endChan:
				node.state = endmsg
				node.balance = node.state.Balance[node.id]
				leaderId = node.state.LeaderId
				break OuterLoop
			case <-time.After(100 * time.Millisecond):
				//simulateNodeFailure(node, 100, leaderId)
				// 故障后重新启动所有goroutine
				go func() {
					for {
						select {
						case <-ctx.Done():
							return
						case <-node.taskChan:
							go func() {
								txStartTime := time.Now()
								node.getTxId(ctx, txStartTime)
							}()
						}
					}
				}()

				go func() {
					for {
						select {
						case <-ctx.Done():
							return
						case check := <-node.checkChan:
							check.Balance = node.state.Balance
							nodesMap[leaderId].checkReplyChan <- check
						}
					}
				}()

				go func() {
					for {
						select {
						case <-ctx.Done():
							return
						case txReq := <-node.txIdReplyChan:
							go node.receiverTx(ctx, txReq)
						}
					}
				}()

				go func() {
					for {
						select {
						case <-ctx.Done():
							return
						case finalTx := <-node.txLeaderChan:
							go node.handleFinalTx(ctx, finalTx)
						}
					}
				}()

				// 新增：故障后重新启动receiver final监听
				go func() {
					for {
						select {
						case <-ctx.Done():
							return
						case finalTx := <-node.txReceiverFinalChan:
							go node.handleFinalTxForReceiver(ctx, finalTx)
						}
					}
				}()
			case current := <-node.checkReplyChan:
				if current.LeaderId != leaderId {
					leaderId = current.LeaderId
					node.balance = node.state.Balance[node.id]
				}
			}
		}
	}
}

func (node *Node) sign(msg interface{}) string {
	msgMarshal, err := json.Marshal(msg)
	if err != nil {
		fmt.Printf("node %v sign err=%v\n", node.id, err)
		os.Exit(-1)
	}
	msgHash := sha256.Sum256(msgMarshal)
	r, s, err := ecdsa.Sign(rand.Reader, node.priKey, msgHash[:])
	if err != nil {
		fmt.Printf("node %v sign err=%v\n", node.id, err)
		os.Exit(-1)
	}
	sig := append(r.Bytes(), s.Bytes()...)
	if err != nil {
		fmt.Printf("node %v sign err=%v\n", node.id, err)
		os.Exit(-1)
	}
	//Utils.ComputeDelay(node.computePower)
	return hex.EncodeToString(sig)
}

func (node *Node) getRandomNode() int {
	keys := reflect.ValueOf(nodesMap).MapKeys()
	for {
		max := big.NewInt(int64(len(nodesMap)))
		k, _ := rand.Int(rand.Reader, max)
		key := int(k.Int64())
		nodeId := keys[key].Interface().(int)
		if nodeId != node.id && node.conditions {
			return nodeId
		}
	}
}

// sender生成交易并立即签名，然后发送给leader
func (node *Node) getTxId(ctx context.Context, txStartTime time.Time) {
	information := txInform{
		Id:       0,
		Epoch:    node.state.Epoch,
		Sender:   node.id,
		Receiver: node.getRandomNode(),
		Amount:   1,
	}
	senderSig := node.sign(information)
	txRequest := Tx{
		txinformation: &information,
		LeaderSig:     "",
		SenderSig:     senderSig,
		ReceiverSig:   "",
		startTime:     txStartTime,
	}
	node.sendTxIdRequest(ctx, node.state.LeaderId, txRequest)
}

// receiver收到leader转发的请求后，签名并发回给leader
func (node *Node) receiverTx(ctx context.Context, tx Tx) {
	tx.RecvStartTime = time.Now() // 记录receiver开始时间
	tx.ReceiverSig = node.sign(tx.txinformation)
	node.sendTxReplyToLeader(ctx, node.state.LeaderId, tx)
}

// 处理最终交易（sender收到）
func (node *Node) handleFinalTx(ctx context.Context, tx Tx) {
	delay := time.Since(tx.startTime).Nanoseconds()
	atomic.AddInt64(&stat.senderDelayNs, delay)
	atomic.AddInt64(&stat.senderCount, 1)
}

// 新增：处理最终交易（receiver收到）
func (node *Node) handleFinalTxForReceiver(ctx context.Context, tx Tx) {
	delay := time.Since(tx.RecvStartTime).Nanoseconds()
	atomic.AddInt64(&stat.receiverDelayNs, delay)
	atomic.AddInt64(&stat.receiverCount, 1)
}

// 重试函数（简化：重新发送请求）
func (node *Node) ReTx(ctx context.Context, txStartTime time.Time, repeat int) {
	information := txInform{
		Id:       0,
		Epoch:    node.state.Epoch,
		Sender:   node.id,
		Receiver: repeat,
		Amount:   1,
	}
	senderSig := node.sign(information)
	txRequest := Tx{
		txinformation: &information,
		LeaderSig:     "",
		SenderSig:     senderSig,
		ReceiverSig:   "",
		startTime:     txStartTime,
	}
	node.sendTxIdRequest(ctx, node.state.LeaderId, txRequest)
}

func (node *Node) initLeader(ctx context.Context, leaderId int) {
	if node.id != leaderId {
		return
	}

	node.leader.txSet = make([]Tx, 0)
	node.leader.enrollmentSet = make(map[int]int)
	node.leader.withdrawalSet = make([]int, 0)
	node.leader.txIdGenerator = make(map[int]int)
	node.leader.pendingTxs = make(map[int]Tx)
	node.leader.nextTxId = 1 // 从1开始
	for nodeId := range nodesMap {
		node.leader.txIdGenerator[nodeId] = 0
	}

	node.leaderCron(ctx)
	makeTaskChan <- struct{}{}
}

type State struct {
	Epoch    int
	LeaderId int
	Balance  map[int]int
	Sig      map[int]string
}

func calculateNextState(state State, txSet []Tx, enrollmentSet map[int]int, withdrawalSet []int) State {
	newState := State{
		Epoch:   state.Epoch + 1,
		Balance: make(map[int]int),
	}

	for k, v := range state.Balance {
		newState.Balance[k] = v
	}

	for k, v := range enrollmentSet {
		newState.Balance[k] += v
	}

	finishedTask = len(txSet)
	fmt.Printf("\nEpoch: %v, leader %v, finishedTask: %v\n", state.Epoch, state.LeaderId, finishedTask)
	if benchDoneChan != nil {
		select {
		case benchDoneChan <- finishedTask:
		default:
		}
	}

	for _, tx := range txSet {
		newState.Balance[tx.txinformation.Receiver] += tx.txinformation.Amount
	}

	newState.LeaderId = leaderSelected(newState)

	return newState
}

func printAndClearStat(epoch int) {
	if epoch <= 1 || stat.tradingPhaseStartTime.IsZero() {
		stat.tradingPhaseMsgCount = 0
		stat.tradingPhaseDataSize = 0
		stat.txCount = 0
		stat.txDuration = 0
		return
	}
	if epoch != 1 {
		fmt.Printf("tradingDuration: %v\ntradingMsgCount: %v, tradingDataSize: %v\ntxCount: %v\n",
			stat.tradingPhaseDuration,
			stat.tradingPhaseMsgCount, stat.tradingPhaseDataSize,
			stat.txCount,
		)
		// 打印 sender 和 receiver 平均延迟
		var avgSenderDelay, avgReceiverDelay time.Duration
		senderDelayNs := atomic.SwapInt64(&stat.senderDelayNs, 0)
		senderCount := atomic.SwapInt64(&stat.senderCount, 0)
		receiverDelayNs := atomic.SwapInt64(&stat.receiverDelayNs, 0)
		receiverCount := atomic.SwapInt64(&stat.receiverCount, 0)
		if senderCount > 0 {
			avgSenderDelay = time.Duration(senderDelayNs / senderCount)
		} else {
			avgSenderDelay = 0
		}
		if receiverCount > 0 {
			avgReceiverDelay = time.Duration(receiverDelayNs / receiverCount)
		} else {
			avgReceiverDelay = 0
		}
		fmt.Printf("avg delay: %v\n", (avgReceiverDelay+avgSenderDelay)/2)
	}
	stat.tradingPhaseMsgCount = 0
	stat.tradingPhaseDataSize = 0
	stat.txCount = 0
	stat.txDuration = 0
}

func (node *Node) leaderCron(ctx context.Context) {
	printAndClearStat(node.state.Epoch)
	stat.tradingPhaseDuration = time.Since(stat.tradingPhaseStartTime)
	stat.tradingPhaseStartTime = time.Now()

	for _, n := range nodesMap {
		go n.startTradingPhase()
	}

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case check := <-node.checkChan:
				check.Balance = node.state.Balance
				nodesMap[check.LeaderId].checkReplyChan <- check
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			newState := calculateNextState(node.state, node.leader.txSet, node.leader.enrollmentSet, node.leader.withdrawalSet)
			for nodeId := range nodesMap {
				go node.sendEndmsg(context.TODO(), nodeId, newState)
			}
			return

		// 处理sender的请求
		case txIdRequest := <-node.txIdRequestChan:
			if node.state.Balance[txIdRequest.txinformation.Sender] < txIdRequest.txinformation.Amount {
				continue
			}
			// 分配唯一ID
			txIdRequest.txinformation.Id = node.leader.nextTxId
			node.leader.nextTxId++
			// 存储pending
			node.leader.pendingTxs[txIdRequest.txinformation.Id] = txIdRequest
			// leader签名
			txIdRequest.LeaderSig = node.sign(txIdRequest.txinformation)
			// 转发给receiver
			go node.sendTxIdReply(ctx, txIdRequest)

		// 处理receiver的回复
		case txReply := <-node.txReplyChan:
			id := txReply.txinformation.Id
			pending, ok := node.leader.pendingTxs[id]
			if !ok {
				continue
			}
			// 组合最终交易
			finalTx := pending
			finalTx.ReceiverSig = txReply.ReceiverSig
			finalTx.RecvStartTime = txReply.RecvStartTime // 传递 receiver 开始时间
			// 更新余额
			node.state.Balance[finalTx.txinformation.Sender] -= finalTx.txinformation.Amount
			// 加入txSet
			node.leader.txSet = append(node.leader.txSet, finalTx)
			// 发送给 sender
			go node.sendTxFinalToSender(ctx, finalTx.txinformation.Sender, finalTx)
			// 发送给 receiver
			go node.sendTxFinalToReceiver(ctx, txReply.txinformation.Receiver, finalTx)
			// 从pending删除
			delete(node.leader.pendingTxs, id)
		}
	}
}

type TxIdSig struct {
	Epoch  int
	TxId   int
	Sender int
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
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txIdRequestChan <- txIdRequest
	}
}

func (node *Node) sendTxIdReply(ctx context.Context, txIdReply Tx) {
	bytes := Utils.CountBytes(txIdReply)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[txIdReply.txinformation.Receiver].txIdReplyChan <- txIdReply
	}
}

// receiver发送签名给leader
func (node *Node) sendTxReplyToLeader(ctx context.Context, to int, tx Tx) {
	bytes := Utils.CountBytes(tx)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txReplyChan <- tx
	}
}

// leader发送最终交易给sender
func (node *Node) sendTxFinalToSender(ctx context.Context, to int, tx Tx) {
	bytes := Utils.CountBytes(tx)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txLeaderChan <- tx
	}
}

// 新增：leader发送最终交易给receiver
func (node *Node) sendTxFinalToReceiver(ctx context.Context, to int, tx Tx) {
	bytes := Utils.CountBytes(tx)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].txReceiverFinalChan <- tx
	}
}

func (node *Node) sendEndmsg(ctx context.Context, to int, end State) {
	bytes := Utils.CountBytes(end)
	Utils.NetworkDelay(bytes)
	select {
	case <-ctx.Done():
		return
	default:
		stat.tradingPhaseMsgCount++
		stat.tradingPhaseDataSize += bytes
		nodesMap[to].endChan <- end
	}
}

func ASGen() (*ecdsa.PrivateKey, ecdsa.PublicKey, error) {
	privKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, ecdsa.PublicKey{}, err
	}
	return privKey, privKey.PublicKey, nil
}

func ASSig(sk *ecdsa.PrivateKey, message []byte) (string, string, error) {
	hashed := sha256.Sum256(message)

	r, s, err := ecdsa.Sign(rand.Reader, sk, hashed[:])
	if err != nil {
		return "", "", err
	}
	return r.String(), s.String(), nil
}

func ASVrf(publicKey ecdsa.PublicKey, message []byte, sigmaR, sigmaS *big.Int) bool {
	hashed := sha256.Sum256(message)
	return ecdsa.Verify(&publicKey, hashed[:], sigmaR, sigmaS)
}

func createNode(id int, balance int) *Node {
	privKey, publKey, err := ASGen()
	if err != nil {
		fmt.Println("createNode error: ", err.Error())
		os.Exit(1)
	}

	power := 1.0 // 所有节点算力一致；不再模拟不同节点的算力差异

	return &Node{
		id:                  id,
		balance:             balance,
		computePower:        power,
		pubkey:              publKey,
		priKey:              privKey,
		pubAddr:             crypto.PubkeyToAddress(publKey).Hex(),
		txIdRequestChan:     make(chan Tx, targetTPS*2),
		txIdReplyChan:       make(chan Tx, targetTPS*2),
		txReplyChan:         make(chan Tx, targetTPS*2),
		txLeaderChan:        make(chan Tx, targetTPS*2),
		txReceiverFinalChan: make(chan Tx, targetTPS*2),
		tradingPhaseChan:    make(chan struct{}, 1),
		endChan:             make(chan State, 2),
		checkChan:           make(chan Checklist, 1),
		checkReplyChan:      make(chan Checklist, 1),
		// taskChan 会在 Run 中动态创建，此处不初始化
	}
}

func convertToDecimal(v int) float64 {
	strV := strconv.Itoa(v)
	decimalStr := "0." + strV
	decimalNum, _ := strconv.ParseFloat(decimalStr, 64)
	return decimalNum
}

func leaderSelected(state State) int {
	xorBalance := 0
	for _, balance := range state.Balance {
		xorBalance ^= balance
	}

	hashInput := strconv.Itoa(xorBalance)
	hash := sha256.Sum256([]byte(hashInput))
	v := new(big.Int).SetBytes(hash[:]).Uint64()

	bound := convertToDecimal(int(v))

	total := 0
	for _, balance := range state.Balance {
		total += balance
	}

	cumulative := 0.0
	for nodeId, balance := range state.Balance {
		cumulative += float64(balance) / float64(total)
		if cumulative >= bound {
			if nodesMap[nodeId].leaderrights {
				return nodeId
			}
		}
	}

	return -1
}

func checkState(node *Node, leaderId int) {
	check := Checklist{
		LeaderId: leaderId,
		Balance:  make(map[int]int),
		nodeId:   node.id}
	nodesMap[check.nodeId].checkChan <- check
}

func simulateNodeFailure(node *Node, downTime int, leaderID int) {
	go func() {
		max := big.NewInt(10000)
		randomValue, _ := rand.Int(rand.Reader, max)
		if randomValue.Int64() == 1 {
			fmt.Printf("Node %d is going offline\n", node.id)
			node.leaderrights = false
			node.conditions = false
			node.txIdRequestChan = nil
			node.txIdReplyChan = nil
			node.txReplyChan = nil
			node.txLeaderChan = nil
			node.txReceiverFinalChan = nil // 新增
			node.endChan = nil
			node.tradingPhaseChan = nil

			time.Sleep(time.Duration(downTime) * time.Millisecond)

			go checkState(node, leaderID)

			fmt.Printf("Node %d is back online\n", node.id)
			node.conditions = true
			node.txIdRequestChan = make(chan Tx, targetTPS*2)
			node.txIdReplyChan = make(chan Tx, targetTPS*2)
			node.txReplyChan = make(chan Tx, targetTPS*2)
			node.txLeaderChan = make(chan Tx, targetTPS*2)
			node.txReceiverFinalChan = make(chan Tx, targetTPS*2) // 新增
			node.tradingPhaseChan = make(chan struct{}, 1)
			node.endChan = make(chan State, 2)
		}
	}()
}

func Run(n, e int) {
	fmt.Println("Ermpc")
	numNode = n
	initBalance = 1000000
	tradingPhaseSecond = e

	tps := 0
	counter := 0
	targetTPS = 9000

	tpsPerNode := targetTPS / (numNode - 1)

	makeTaskChan = make(chan struct{}, 1)
	nodesMap = make(map[int]*Node)

	max := big.NewInt(int64(numNode))
	ld, _ := rand.Int(rand.Reader, max)
	leaderId := int(ld.Int64())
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
	fmt.Printf("average tps: %d\n", tps/counter)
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
	fmt.Println("Ermpc benchmark", distType)

	numNode = n
	tradingPhaseSecond = e
	targetTPS = benchload.TargetCap(totalTxPerEpoch, numNode)
	initBalance = benchload.InitialBalance(totalTxPerEpoch, epochs)
	seed = benchload.NowSeed(seed)

	benchDoneChan = make(chan int, epochs+2)
	makeTaskChan = make(chan struct{}, 1)
	nodesMap = make(map[int]*Node)
	stat = Stat{}

	max := big.NewInt(int64(numNode))
	ld, _ := rand.Int(rand.Reader, max)
	leaderId := int(ld.Int64())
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

		start := time.Now()
		finished := <-benchDoneChan
		<-makeTaskChan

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

	res := benchload.Aggregate("Ermpc", distType, n, e, totalTxPerEpoch, benchEpochs)
	fmt.Printf("bench avg tps: %.2f, avg finished: %.2f\n", res.AvgTPS, res.AvgFinished)
	return res
}
