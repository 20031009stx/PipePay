package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	concurrency "src/Concurrency"
	ermpc "src/Ermpc"
	hyperpay "src/HyperPay"
	payhub "src/PayHub"
	scutumpay "src/ScutumPay"
	"src/balancebench"
	"src/benchload"
)

type matrixRow struct {
	Experiment      string
	Scheme          string
	Distribution    string
	LoadLevel       string
	LoadTPS         int
	TotalTxPerEpoch int
	NumNode         int
	TradingSeconds  int
	Epochs          int
	FinishedTotal   int
	AvgFinished     float64
	AvgTPS          float64
}

func main() {
	scheme := flag.String("scheme", "all", "all | ermpc | payhub | hyperpay | concurrency | scutumpay")
	dist := flag.String("dist", "all", "all | uniform | gaussian | poisson")
	n := flag.Int("n", 300, "number of nodes")
	e := flag.Int("e", 60, "trading phase seconds per epoch")
	total := flag.Int("total", 30000, "fixed generated transactions per epoch; ignored in matrix mode because matrix loads are offered TPS")
	loadTPS := flag.Int("load-tps", 0, "optional offered transactions per second for single-run mode; if >0, total_tx_per_epoch = load-tps * e")
	epochs := flag.Int("epochs", 5, "epochs per experiment")
	seed := flag.Int64("seed", 1, "random seed; 0 means current time")
	matrix := flag.String("matrix", "", "empty | nodes | period | all. nodes: e=30, n=20,50,100,200,300. period: n=200, e=2,5,10,30,60")
	out := flag.String("out", "", "optional csv output path for matrix mode")
	matrixLoads := flag.String("matrix-loads", "light:5000,medium:10000,heavy:20000", "matrix load list, format name:tps,name:tps; e.g. huge:40000")
	appendOut := flag.Bool("append", false, "append matrix rows to existing csv instead of overwriting; header is written only for new files")
	progress := flag.Bool("progress", true, "show matrix progress bar and ETA")
	verbose := flag.Bool("verbose", false, "print raw child-process logs during matrix mode")
	balanceMode := flag.Bool("balance", false, "run balance-depletion/recharge time-series experiment")
	balanceSchemes := flag.String("balance-schemes", "all", "balance mode schemes: all | scutumpay,concurrency,payhub,hyperpay")
	balanceTPS := flag.Int("balance-tps", 10000, "offered TPS in balance mode")
	balanceDuration := flag.Int("balance-duration", 40, "observation duration in seconds for balance mode")
	balanceInitial := flag.Int("balance-initial", 100, "initial balance per node in balance mode")
	balanceRecharge := flag.Int("balance-recharge", 200, "recharge amount per node in balance mode")
	balanceRechargeAt := flag.Float64("balance-recharge-at", 10.0, "common recharge event time in seconds; set negative for auto saturation-triggered recharge")
	balanceSatWindow := flag.Int("balance-saturation-window", 3, "auto recharge window: seconds with no new completions before recharge when -balance-recharge-at < 0")
	balanceAmountMin := flag.Int("balance-amount-min", 3, "minimum transaction amount in balance mode")
	balanceAmountMax := flag.Int("balance-amount-max", 5, "maximum transaction amount in balance mode")
	balanceSampleStep := flag.Int("balance-sample-step", 1, "time-series sample interval in seconds")
	balanceCreditReceiver := flag.Bool("balance-credit-receiver", true, "credit receiver balance after a completed transaction; true models liquidity flow. PayHub still delays received funds until the next epoch boundary")
	balanceOut := flag.String("balance-out", "balance_timeseries.csv", "balance mode time-series csv output path")
	balanceEventsOut := flag.String("balance-events-out", "balance_events.csv", "balance mode recharge/event summary csv output path")
	flag.Parse()

	if *balanceMode {
		runBalanceMode(*balanceSchemes, *n, *e, *dist, *balanceTPS, *balanceDuration, *balanceInitial, *balanceRecharge, *balanceRechargeAt, *balanceSatWindow, *balanceAmountMin, *balanceAmountMax, *balanceSampleStep, *balanceCreditReceiver, *seed, *balanceOut, *balanceEventsOut)
		return
	}

	if *loadTPS > 0 {
		*total = (*loadTPS) * (*e)
	}

	if *matrix != "" {
		runMatrix(strings.ToLower(*matrix), *scheme, *dist, *epochs, *seed, *out, *matrixLoads, *appendOut, *progress, *verbose)
		return
	}

	if strings.EqualFold(*scheme, "all") || strings.EqualFold(*dist, "all") {
		runAll(*scheme, *dist, *n, *e, *total, *epochs, *seed)
		return
	}

	res := runOne(strings.ToLower(*scheme), strings.ToLower(*dist), *n, *e, *total, *epochs, *seed)
	b, _ := json.Marshal(res)
	fmt.Printf("BENCH_RESULT_JSON=%s\n", string(b))
}

func expandSchemes(schemeArg string) []string {
	if strings.EqualFold(schemeArg, "all") {
		return []string{"ermpc", "payhub", "hyperpay", "concurrency", "scutumpay"}
	}
	return []string{strings.ToLower(schemeArg)}
}

func expandDists(distArg string) []string {
	if strings.EqualFold(distArg, "all") {
		return []string{"uniform", "gaussian", "poisson"}
	}
	return []string{strings.ToLower(distArg)}
}

func runBalanceMode(schemesSpec string, n int, e int, dist string, offeredTPS int, duration int, initialBalance int, rechargeAmount int, rechargeAt float64, satWindow int, amountMin int, amountMax int, sampleStep int, creditReceiver bool, seed int64, outPath string, eventsOutPath string) {
	schemes := balancebench.ExpandSchemes(schemesSpec)
	if strings.EqualFold(dist, "all") {
		dist = "uniform"
	}
	cfg := balancebench.Config{
		Schemes:           schemes,
		NumNode:           n,
		OfferedTPS:        offeredTPS,
		DurationSeconds:   duration,
		SampleStepSeconds: sampleStep,
		EpochSeconds:      e,
		InitialBalance:    initialBalance,
		RechargeAmount:    rechargeAmount,
		RechargeAtSeconds: rechargeAt,
		SaturationWindowS: satWindow,
		AmountMin:         amountMin,
		AmountMax:         amountMax,
		Dist:              strings.ToLower(dist),
		Seed:              seed,
		CreditReceiver:    creditReceiver,
	}
	output := balancebench.Run(cfg)
	if err := balancebench.WriteSamplesCSV(outPath, output.Samples); err != nil {
		fmt.Fprintf(os.Stderr, "write balance time-series csv failed: %v\n", err)
		os.Exit(1)
	}
	if err := balancebench.WriteEventsCSV(eventsOutPath, output.Events); err != nil {
		fmt.Fprintf(os.Stderr, "write balance event csv failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("\n===== BALANCE EXPERIMENT SUMMARY =====")
	fmt.Println("scheme,recharge_time_s,cumulative_before_recharge,cumulative_final,generated,accepted,invalid")
	for _, ev := range output.Events {
		fmt.Printf("%s,%.3f,%d,%d,%d,%d,%d\n", ev.Scheme, ev.RechargeTimeSeconds, ev.CumulativeBeforeRecharge, ev.CumulativeFinal, ev.Generated, ev.Accepted, ev.Invalid)
	}
	abs1, _ := filepath.Abs(outPath)
	abs2, _ := filepath.Abs(eventsOutPath)
	fmt.Printf("\nBalance time-series CSV saved to: %s\n", abs1)
	fmt.Printf("Balance event CSV saved to: %s\n", abs2)
	if !creditReceiver {
		fmt.Println("Note: -balance-credit-receiver=true means received funds flow to the receiver and can be reused. PayHub applies epoch-delayed receiver liquidity: funds received in epoch k become spendable from epoch k+1.")
	}
}

func runAll(schemeArg, distArg string, n, e, total, epochs int, seed int64) {
	schemes := expandSchemes(schemeArg)
	dists := expandDists(distArg)

	results := make([]benchload.Result, 0, len(schemes)*len(dists))
	for _, d := range dists {
		for _, s := range schemes {
			res, ok := runOneSubprocess(s, d, n, e, total, epochs, seed, true)
			if ok {
				results = append(results, res)
			}
		}
	}

	fmt.Println("\n===== SUMMARY =====")
	fmt.Println("scheme,distribution,total_tx_per_epoch,offered_tps,epochs,avg_finished,avg_tps")
	for _, r := range results {
		offeredTPS := 0
		if r.TradingSeconds > 0 {
			offeredTPS = r.TotalTxPerEpoch / r.TradingSeconds
		}
		fmt.Printf("%s,%s,%d,%d,%d,%.2f,%.2f\n", r.Scheme, r.Distribution, r.TotalTxPerEpoch, offeredTPS, r.Epochs, r.AvgFinished, r.AvgTPS)
	}
}

func runOneSubprocess(s, d string, n, e, total, epochs int, seed int64, echoOutput bool) (benchload.Result, bool) {
	args := []string{
		"-scheme", s,
		"-dist", d,
		"-n", fmt.Sprint(n),
		"-e", fmt.Sprint(e),
		"-total", fmt.Sprint(total),
		"-epochs", fmt.Sprint(epochs),
		"-seed", fmt.Sprint(seed),
	}
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = os.Environ()

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		fmt.Fprintf(os.Stderr, "stdout pipe failed: %v\n", err)
		return benchload.Result{}, false
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		fmt.Fprintf(os.Stderr, "stderr pipe failed: %v\n", err)
		return benchload.Result{}, false
	}
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "experiment start failed: scheme=%s dist=%s n=%d e=%d total=%d err=%v\n", s, d, n, e, total, err)
		return benchload.Result{}, false
	}

	var mu sync.Mutex
	outputLines := make([]string, 0, 256)
	jsonLine := ""
	completedEpochs := 0
	caseStart := time.Now()
	doneHeartbeat := make(chan struct{})

	appendLine := func(line string) {
		mu.Lock()
		outputLines = append(outputLines, line)
		if strings.HasPrefix(line, "BENCH_RESULT_JSON=") {
			jsonLine = line
		}
		if ep, ok := parseBenchEpoch(line); ok && ep > completedEpochs {
			completedEpochs = ep
		}
		mu.Unlock()
	}

	var wg sync.WaitGroup
	scanPipe := func(pipe interface{ Read([]byte) (int, error) }) {
		defer wg.Done()
		scanner := bufio.NewScanner(pipe)
		scanner.Buffer(make([]byte, 1024), 1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			appendLine(line)
			if echoOutput {
				fmt.Println(line)
				continue
			}
			if strings.HasPrefix(line, "bench epoch=") || strings.HasPrefix(line, "bench avg") {
				fmt.Printf("  CASE_EPOCH scheme=%s dist=%s n=%d e=%d total=%d | %s\n", s, d, n, e, total, line)
			}
		}
	}
	wg.Add(2)
	go scanPipe(stdout)
	go scanPipe(stderr)

	if !echoOutput {
		go func() {
			ticker := time.NewTicker(30 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-doneHeartbeat:
					return
				case <-ticker.C:
					mu.Lock()
					ep := completedEpochs
					mu.Unlock()
					elapsed := time.Since(caseStart).Round(time.Second)
					eta := estimateCaseETA(elapsed, ep, epochs, e)
					fmt.Printf("  CASE_RUNNING scheme=%s dist=%s n=%d e=%d total=%d epochs=%d/%d elapsed=%s case_eta≈%s\n",
						s, d, n, e, total, ep, epochs, elapsed, eta)
				}
			}
		}()
	}

	err = cmd.Wait()
	close(doneHeartbeat)
	wg.Wait()

	if err != nil {
		mu.Lock()
		outText := strings.Join(outputLines, "\n")
		mu.Unlock()
		fmt.Fprintf(os.Stderr, "experiment failed: scheme=%s dist=%s n=%d e=%d total=%d err=%v\n", s, d, n, e, total, err)
		if !echoOutput {
			fmt.Fprintf(os.Stderr, "----- child output begin -----\n%s\n----- child output end -----\n", outText)
		}
		return benchload.Result{}, false
	}

	mu.Lock()
	line := jsonLine
	mu.Unlock()
	const prefix = "BENCH_RESULT_JSON="
	if strings.HasPrefix(line, prefix) {
		var r benchload.Result
		if json.Unmarshal([]byte(strings.TrimPrefix(line, prefix)), &r) == nil {
			return r, true
		}
	}
	fmt.Fprintf(os.Stderr, "BENCH_RESULT_JSON not found: scheme=%s dist=%s n=%d e=%d total=%d\n", s, d, n, e, total)
	return benchload.Result{}, false
}

func parseBenchEpoch(line string) (int, bool) {
	if !strings.HasPrefix(line, "bench epoch=") {
		return 0, false
	}
	var ep int
	if _, err := fmt.Sscanf(line, "bench epoch=%d", &ep); err != nil {
		return 0, false
	}
	return ep, true
}

func estimateCaseETA(elapsed time.Duration, completedEpochs, totalEpochs, tradingSeconds int) time.Duration {
	if totalEpochs <= 0 || completedEpochs >= totalEpochs {
		return 0
	}
	if completedEpochs > 0 {
		avg := elapsed / time.Duration(completedEpochs)
		return (avg * time.Duration(totalEpochs-completedEpochs)).Round(time.Second)
	}
	minTotal := time.Duration(tradingSeconds*totalEpochs) * time.Second
	if elapsed >= minTotal {
		return 0
	}
	return (minTotal - elapsed).Round(time.Second)
}

func runMatrix(matrix, schemeArg, distArg string, epochs int, seed int64, outPath string, matrixLoadsSpec string, appendOut bool, showProgress bool, verboseChild bool) {
	// Load levels are offered transaction rates, not total transactions per epoch.
	// For each case: total_tx_per_epoch = LoadTPS * e.
	loadLevels, err := parseLoadLevels(matrixLoadsSpec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid -matrix-loads: %v\n", err)
		os.Exit(2)
	}
	nodeList := []int{20, 50, 100, 200, 300}
	periodList := []int{2, 5, 10, 30, 60}
	schemes := expandSchemes(schemeArg)
	dists := expandDists(distArg)
	if epochs <= 0 {
		epochs = 20
	}

	if matrix != "nodes" && matrix != "period" && matrix != "all" {
		fmt.Fprintf(os.Stderr, "unknown matrix: %s, use nodes | period | all\n", matrix)
		os.Exit(2)
	}

	totalCases := countMatrixCases(matrix, len(loadLevels), len(nodeList), len(periodList), len(schemes), len(dists))
	progress := newProgressTracker(totalCases, showProgress)

	rows := make([]matrixRow, 0, totalCases)
	runCase := func(experiment, loadName string, loadTPS, n, e int) {
		total := loadTPS * e
		for _, d := range dists {
			for _, s := range schemes {
				label := fmt.Sprintf("experiment=%s scheme=%s dist=%s load=%s offered_tps=%d total=%d n=%d e=%d epochs=%d",
					experiment, s, d, loadName, loadTPS, total, n, e, epochs)
				progress.Begin(label)
				res, ok := runOneSubprocess(s, d, n, e, total, epochs, seed, verboseChild)
				if !ok {
					progress.Fail(label)
					continue
				}
				rows = append(rows, matrixRow{
					Experiment:      experiment,
					Scheme:          res.Scheme,
					Distribution:    res.Distribution,
					LoadLevel:       loadName,
					LoadTPS:         loadTPS,
					TotalTxPerEpoch: total,
					NumNode:         n,
					TradingSeconds:  e,
					Epochs:          epochs,
					FinishedTotal:   res.FinishedTotal,
					AvgFinished:     res.AvgFinished,
					AvgTPS:          res.AvgTPS,
				})
				progress.Done(label, rows[len(rows)-1])
				printMatrixSummary(rows[len(rows)-1])
			}
		}
	}

	if matrix == "nodes" || matrix == "all" {
		for _, load := range loadLevels {
			for _, n := range nodeList {
				runCase("nodes", load.Name, load.LoadTPS, n, 30)
			}
		}
	}
	if matrix == "period" || matrix == "all" {
		for _, load := range loadLevels {
			for _, e := range periodList {
				runCase("period", load.Name, load.LoadTPS, 200, e)
			}
		}
	}
	fmt.Println("\n===== MATRIX SUMMARY =====")
	fmt.Println("experiment,scheme,distribution,load_level,offered_tps,total_tx_per_epoch,n,e,epochs,finished_total,avg_finished,avg_tps")
	for _, row := range rows {
		fmt.Printf("%s,%s,%s,%s,%d,%d,%d,%d,%d,%d,%.2f,%.2f\n",
			row.Experiment, row.Scheme, row.Distribution, row.LoadLevel, row.LoadTPS, row.TotalTxPerEpoch,
			row.NumNode, row.TradingSeconds, row.Epochs, row.FinishedTotal, row.AvgFinished, row.AvgTPS)
	}

	if outPath == "" {
		outPath = defaultMatrixCSVName(matrix)
	}
	if err := writeMatrixCSV(outPath, rows, appendOut); err != nil {
		fmt.Fprintf(os.Stderr, "write csv failed: %v\n", err)
		return
	}
	abs, _ := filepath.Abs(outPath)
	fmt.Printf("\nCSV saved to: %s\n", abs)
}

type loadLevel struct {
	Name    string
	LoadTPS int
}

func parseLoadLevels(spec string) ([]loadLevel, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, fmt.Errorf("empty load list")
	}
	parts := strings.Split(spec, ",")
	loads := make([]loadLevel, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		fields := strings.Split(part, ":")
		if len(fields) != 2 {
			return nil, fmt.Errorf("load item %q must be name:tps", part)
		}
		name := strings.TrimSpace(fields[0])
		if name == "" {
			return nil, fmt.Errorf("load item %q has empty name", part)
		}
		tps, err := strconv.Atoi(strings.TrimSpace(fields[1]))
		if err != nil || tps <= 0 {
			return nil, fmt.Errorf("load item %q has invalid tps", part)
		}
		loads = append(loads, loadLevel{Name: name, LoadTPS: tps})
	}
	if len(loads) == 0 {
		return nil, fmt.Errorf("no valid load levels")
	}
	return loads, nil
}

func countMatrixCases(matrix string, loadCount, nodeCount, periodCount, schemeCount, distCount int) int {
	base := 0
	if matrix == "nodes" || matrix == "all" {
		base += loadCount * nodeCount
	}
	if matrix == "period" || matrix == "all" {
		base += loadCount * periodCount
	}
	return base * schemeCount * distCount
}

type progressTracker struct {
	total   int
	done    int
	failed  int
	start   time.Time
	enabled bool
}

func newProgressTracker(total int, enabled bool) *progressTracker {
	p := &progressTracker{total: total, start: time.Now(), enabled: enabled}
	if enabled {
		fmt.Printf("\n===== MATRIX PROGRESS total_cases=%d =====\n", total)
		fmt.Println(p.statusLine("READY", "waiting to start"))
	}
	return p
}

func (p *progressTracker) Begin(label string) {
	if !p.enabled {
		return
	}
	fmt.Println(p.statusLine("RUNNING", label))
}

func (p *progressTracker) Done(label string, row matrixRow) {
	if !p.enabled {
		p.done++
		return
	}
	p.done++
	summary := fmt.Sprintf("DONE %s avg_finished=%.2f avg_tps=%.2f", label, row.AvgFinished, row.AvgTPS)
	fmt.Println(p.statusLine("DONE", summary))
}

func (p *progressTracker) Fail(label string) {
	if !p.enabled {
		p.done++
		p.failed++
		return
	}
	p.done++
	p.failed++
	fmt.Println(p.statusLine("FAILED", label))
}

func (p *progressTracker) statusLine(status, detail string) string {
	percent := 0.0
	if p.total > 0 {
		percent = float64(p.done) * 100.0 / float64(p.total)
	}
	width := 30
	filled := 0
	if p.total > 0 {
		filled = int(float64(width) * float64(p.done) / float64(p.total))
		if filled > width {
			filled = width
		}
	}
	bar := strings.Repeat("#", filled) + strings.Repeat("-", width-filled)
	elapsed := time.Since(p.start).Round(time.Second)
	eta := "--"
	if p.done > 0 && p.done < p.total {
		avgPerCase := time.Duration(int64(time.Since(p.start)) / int64(p.done))
		eta = (avgPerCase * time.Duration(p.total-p.done)).Round(time.Second).String()
	} else if p.done >= p.total {
		eta = "0s"
	}
	return fmt.Sprintf("[%s] %s %5.1f%% %d/%d failed=%d elapsed=%s eta=%s | %s",
		bar, status, percent, p.done, p.total, p.failed, elapsed, eta, detail)
}

func printMatrixSummary(row matrixRow) {
	fmt.Printf("MATRIX_RESULT experiment=%s scheme=%s dist=%s load=%s offered_tps=%d total=%d n=%d e=%d epochs=%d avg_finished=%.2f avg_tps=%.2f\n",
		row.Experiment, row.Scheme, row.Distribution, row.LoadLevel, row.LoadTPS, row.TotalTxPerEpoch,
		row.NumNode, row.TradingSeconds, row.Epochs, row.AvgFinished, row.AvgTPS)
}

func defaultMatrixCSVName(matrix string) string {
	switch matrix {
	case "nodes":
		return "matrix_nodes.csv"
	case "period":
		return "matrix_period.csv"
	default:
		return "matrix_all.csv"
	}
}

func writeMatrixCSV(path string, rows []matrixRow, appendRows bool) error {
	flags := os.O_CREATE | os.O_WRONLY
	writeHeader := true
	if appendRows {
		flags |= os.O_APPEND
		if info, err := os.Stat(path); err == nil && info.Size() > 0 {
			writeHeader = false
		}
	} else {
		flags |= os.O_TRUNC
	}
	f, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	if writeHeader {
		if err := w.Write([]string{"experiment", "scheme", "distribution", "load_level", "offered_tps", "total_tx_per_epoch", "n", "e", "epochs", "finished_total", "avg_finished", "avg_tps"}); err != nil {
			return err
		}
	}
	for _, row := range rows {
		if err := w.Write([]string{
			row.Experiment,
			row.Scheme,
			row.Distribution,
			row.LoadLevel,
			fmt.Sprint(row.LoadTPS),
			fmt.Sprint(row.TotalTxPerEpoch),
			fmt.Sprint(row.NumNode),
			fmt.Sprint(row.TradingSeconds),
			fmt.Sprint(row.Epochs),
			fmt.Sprint(row.FinishedTotal),
			fmt.Sprintf("%.6f", row.AvgFinished),
			fmt.Sprintf("%.6f", row.AvgTPS),
		}); err != nil {
			return err
		}
	}
	return w.Error()
}

func runOne(scheme, dist string, n, e, total, epochs int, seed int64) benchload.Result {
	switch scheme {
	case "ermpc":
		return ermpc.RunBenchmark(n, e, total, epochs, dist, seed)
	case "payhub", "garou":
		return payhub.RunBenchmark(n, e, total, epochs, dist, seed)
	case "hyperpay":
		return hyperpay.RunBenchmark(n, e, total, epochs, dist, seed)
	case "concurrency", "con":
		return concurrency.RunBenchmark(n, e, total, epochs, dist, seed)
	case "scutumpay", "scutum":
		return scutumpay.RunBenchmark(n, e, total, epochs, dist, seed)
	default:
		fmt.Fprintf(os.Stderr, "unknown scheme: %s\n", scheme)
		os.Exit(2)
	}
	return benchload.Result{}
}
