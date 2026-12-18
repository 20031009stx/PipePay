package main

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"fairbenchmark/protocols"
	"fairbenchmark/sim"
)

type load struct {
	label string
	tps   int
}

type experiment struct {
	sweeps []string
	n, e   int
}

type runRecord struct {
	RunID       string        `json:"run_id"`
	BuildSHA256 string        `json:"build_sha256"`
	GoVersion   string        `json:"go_version"`
	Host        string        `json:"host"`
	Platform    string        `json:"platform"`
	Load        string        `json:"load_level"`
	FirstSeed   int64         `json:"first_seed"`
	SeedCount   int           `json:"seed_count"`
	Repeat      int           `json:"repeat"`
	RepeatCount int           `json:"repeats_per_seed"`
	OfferedTPS  float64       `json:"offered_tps"`
	Sweeps      []string      `json:"sweeps"`
	WallSeconds float64       `json:"runner_wall_seconds"`
	Result      sim.RunResult `json:"result"`
}

var constructors = map[string]func() sim.Protocol{
	"pipepay":   protocols.NewPipePay,
	"garou":     protocols.NewGarou,
	"scutumpay": protocols.NewScutumPay,
	"hyperpay":  protocols.NewHyperPay,
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var cfg sim.Config
	scheme := flag.String("scheme", "all", "all or comma-separated pipepay,garou,scutumpay,hyperpay")
	dist := flag.String("dist", "all", "all or comma-separated uniform,gaussian,poisson")
	n := flag.Int("n", 200, "participants in a single configuration")
	e := flag.Int("e", 30, "seconds per offered window in a single configuration")
	total := flag.Int("total", 0, "offered payments per window in a single configuration")
	loadTPS := flag.Int("load-tps", 0, "offered TPS in a single configuration (default 10000)")
	flag.IntVar(&cfg.Epochs, "epochs", 10, "successive epochs per run")
	flag.Int64Var(&cfg.Seed, "seed", 1, "first workload seed")
	seeds := flag.Int("seeds", 1, "number of consecutive workload seeds per configuration (matrix default 10)")
	repeats := flag.Int("repeats", 1, "runs per configuration and seed (matrix default 3)")
	matrix := flag.String("matrix", "", "nodes, period, or all")
	nodes := flag.String("nodes", "20,50,100,200,300", "node counts for the nodes sweep")
	periods := flag.String("periods", "2,5,10,30,60", "windows for the period sweep")
	matrixLoads := flag.String("matrix-loads", "light:10000,medium:20000,heavy:40000", "matrix workloads")
	out := flag.String("out", "", "new CSV output path; optional for single configurations")
	raw := flag.String("raw", "", "new JSONL output path (default CSV path + .jsonl)")
	flag.IntVar(&cfg.LinkMbps, "link-mbps", 20, "decimal Mbps per modeled link")
	flag.BoolVar(&cfg.FullDuplex, "full-duplex", true, "independent capacity per direction")
	flag.DurationVar(&cfg.LinkQueue, "link-queue", 2*time.Second, "maximum serialization wait before a message is dropped")
	flag.DurationVar(&cfg.MaxDrain, "max-drain", 2*time.Minute, "mark a run failed if an epoch stalls this long after offers stop")
	flag.IntVar(&cfg.CPUWorkers, "workers", 1, "virtual workers per participant")
	flag.IntVar(&cfg.CPUQueue, "cpu-queue", 8192, "pending-work limit for new payments at each participant")
	initialBalance := flag.Int64("initial-balance", 0, "opening balance per participant; zero selects a well-funded run")
	flag.BoolVar(&cfg.Pipeline, "pipeline", true, "overlap successive PipePay epochs")
	flag.BoolVar(&cfg.PreSettle, "pre-settlement", true, "enable early PipePay batches")
	flag.Parse()

	if *matrix != "" {
		explicit := make(map[string]bool)
		flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
		if !explicit["seeds"] {
			*seeds = 10
		}
		if !explicit["repeats"] {
			*repeats = 3
		}
	}
	schemes, err := selection(*scheme, []string{"pipepay", "garou", "scutumpay", "hyperpay"})
	if err != nil {
		return err
	}
	distributions, err := selection(*dist, []string{"uniform", "gaussian", "poisson"})
	if err != nil {
		return err
	}
	if *seeds < 1 || *repeats < 1 || cfg.Epochs < 1 || *total < 0 || *loadTPS < 0 || *initialBalance < 0 ||
		cfg.LinkMbps < 1 || cfg.LinkQueue < 0 || cfg.MaxDrain <= 0 || cfg.CPUWorkers < 1 || cfg.CPUQueue < 1 ||
		(*total != 0 && *loadTPS != 0) || (*matrix != "" && (*total != 0 || *loadTPS != 0)) {
		return errors.New("invalid experiment flags; use at most one nonnegative single-run load option, or -matrix-loads for a sweep")
	}
	if cfg.Seed > 1<<63-1-int64(*seeds-1) {
		return errors.New("workload seed range overflows int64")
	}
	configs, err := experiments(*matrix, *n, *e, *nodes, *periods)
	if err != nil {
		return err
	}
	loads := []load{{label: "custom", tps: *loadTPS}}
	if *matrix != "" {
		loads, err = parseLoads(*matrixLoads)
		if err != nil {
			return err
		}
		if *out == "" {
			*out = "matrix_" + *matrix + ".csv"
		}
	} else if *total == 0 && *loadTPS == 0 {
		loads[0].tps = 10000
	}
	if *out != "" && *raw == "" {
		*raw = *out + ".jsonl"
	}
	build, err := buildHash()
	if err != nil {
		return err
	}
	host, _ := os.Hostname()
	output, err := openOutput(*out, *raw)
	if err != nil {
		return err
	}
	defer output.close()

	var failed int
	baseSeed := cfg.Seed
	started := time.Now().UTC().Format("20060102T150405.000000000Z")
	runNumber := 0
	for _, c := range configs {
		cfg.Nodes, cfg.Window = c.n, time.Duration(c.e)*time.Second
		for _, rate := range loads {
			cfg.Total = *total
			if cfg.Total == 0 {
				if rate.tps > int(^uint(0)>>1)/c.e {
					return errors.New("configured load overflows the number of payments")
				}
				cfg.Total = rate.tps * c.e
			}
			cfg.InitialBalance = *initialBalance
			if cfg.InitialBalance == 0 {
				cfg.InitialBalance = int64(cfg.Total)*int64(cfg.Epochs) + 1
			}
			for seedOffset := 0; seedOffset < *seeds; seedOffset++ {
				cfg.Seed = baseSeed + int64(seedOffset)
				for repeat := 1; repeat <= *repeats; repeat++ {
					for _, distribution := range distributions {
						cfg.Dist = distribution
						for _, scheme := range schemes {
							runNumber++
							wallStart := time.Now()
							result, err := sim.Run(cfg, constructors[scheme]())
							if err != nil {
								return fmt.Errorf("%s: %w", scheme, err)
							}
							record := runRecord{
								RunID: fmt.Sprintf("%s-%04d", started, runNumber), BuildSHA256: build,
								GoVersion: runtime.Version(), Host: host, Platform: runtime.GOOS + "/" + runtime.GOARCH,
								Load: rate.label, FirstSeed: baseSeed, SeedCount: *seeds, Repeat: repeat,
								RepeatCount: *repeats, OfferedTPS: float64(cfg.Total) / float64(c.e),
								Sweeps: c.sweeps, WallSeconds: time.Since(wallStart).Seconds(), Result: result,
							}
							if err := output.append(record); err != nil {
								return err
							}
							fmt.Fprintf(os.Stderr, "%s %s n=%d e=%d load=%.0f seed=%d repeat=%d/%d status=%s committed=%d rate=%.2f wall=%.3fs\n",
								result.Scheme, distribution, c.n, c.e, record.OfferedTPS, cfg.Seed, repeat, *repeats, result.Status,
								result.Committed, result.TPS, record.WallSeconds)
							if result.Status != "ok" {
								failed++
								fmt.Fprintln(os.Stderr, result.Failure)
							}
						}
					}
				}
			}
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d runs failed; see raw records for partial counts and the failure reasons", failed)
	}
	return nil
}

func selection(arg string, supported []string) ([]string, error) {
	arg = strings.ToLower(strings.TrimSpace(arg))
	if arg == "all" {
		return supported, nil
	}
	aliases := map[string]string{"payhub": "garou", "concurrency": "pipepay", "con": "pipepay", "scutum": "scutumpay"}
	var result []string
	for _, item := range strings.Split(arg, ",") {
		item = strings.TrimSpace(item)
		if alias, ok := aliases[item]; ok {
			item = alias
		}
		valid := false
		for _, value := range supported {
			valid = valid || item == value
		}
		for _, previous := range result {
			if item == previous {
				return nil, fmt.Errorf("repeated selection %q", item)
			}
		}
		if !valid {
			return nil, fmt.Errorf("unsupported selection %q (choose from %s)", item, strings.Join(supported, ", "))
		}
		result = append(result, item)
	}
	return result, nil
}

func positiveList(arg string) ([]int, error) {
	var result []int
	seen := make(map[int]bool)
	for _, field := range strings.Split(arg, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(field))
		if err != nil || n < 1 || seen[n] {
			return nil, fmt.Errorf("expected unique positive integers: %q", arg)
		}
		seen[n] = true
		result = append(result, n)
	}
	return result, nil
}

func experiments(matrix string, n, e int, nodeList, periodList string) ([]experiment, error) {
	if n < 3 || e < 1 {
		return nil, errors.New("require at least 3 nodes and a positive epoch duration")
	}
	if matrix == "" {
		return []experiment{{sweeps: []string{"single"}, n: n, e: e}}, nil
	}
	if matrix != "nodes" && matrix != "period" && matrix != "all" {
		return nil, fmt.Errorf("unknown sweep %q", matrix)
	}
	var result []experiment
	add := func(sweep string, n, e int) {
		for i := range result {
			if result[i].n == n && result[i].e == e {
				result[i].sweeps = append(result[i].sweeps, sweep)
				return
			}
		}
		result = append(result, experiment{sweeps: []string{sweep}, n: n, e: e})
	}
	if matrix == "nodes" || matrix == "all" {
		all, err := positiveList(nodeList)
		if err != nil {
			return nil, err
		}
		for _, nodes := range all {
			if nodes < 3 {
				return nil, errors.New("node sweep requires at least 3 nodes per case")
			}
			add("nodes", nodes, e)
		}
	}
	if matrix == "period" || matrix == "all" {
		all, err := positiveList(periodList)
		if err != nil {
			return nil, err
		}
		for _, seconds := range all {
			add("period", n, seconds)
		}
	}
	return result, nil
}

func parseLoads(spec string) ([]load, error) {
	var result []load
	seen := make(map[string]bool)
	for _, entry := range strings.Split(spec, ",") {
		label, value, found := strings.Cut(strings.TrimSpace(entry), ":")
		tps, err := strconv.Atoi(value)
		if !found || err != nil || tps < 1 || label == "" || seen[label] {
			return nil, fmt.Errorf("invalid load %q (expected unique label:positive_tps)", entry)
		}
		seen[label] = true
		result = append(result, load{label: label, tps: tps})
	}
	return result, nil
}

func buildHash() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", err
	}
	binary, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer binary.Close()
	h := sha256.New()
	if _, err := io.Copy(h, binary); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type runOutput struct {
	table *os.File
	csv   *csv.Writer
	raw   *os.File
	json  *json.Encoder
}

func openOutput(tablePath, rawPath string) (*runOutput, error) {
	o := &runOutput{}
	if tablePath != "" {
		f, err := os.OpenFile(tablePath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
		if err != nil {
			return nil, err
		}
		o.table = f
		o.csv = csv.NewWriter(f)
		header := "experiment,scheme,distribution,load_level,offered_tps,total_tx_per_epoch,n,e,epochs," +
			"finished_total,avg_tps,mean_epoch_tps,virtual_seconds,planned,offered,admitted,receipted,recipient_proof,rejected,unresolved," +
			"receipt_samples,receipt_p50_ms,receipt_p95_ms,receipt_p99_ms,recipient_samples,recipient_p50_ms,recipient_p95_ms,recipient_p99_ms," +
			"commit_samples,commit_p50_ms,commit_p95_ms,commit_p99_ms,delivered_payload_bytes,queue_dropped,max_queue_wait_ms," +
			"status,failure,seed,repeat,first_seed,seed_count,repeats_per_seed,trace_sha256," +
			"link_mbps,full_duplex,link_queue_ns,max_drain_ns,workers,cpu_queue,initial_balance,pipeline,pre_settlement,platform,go_version,host,run_id,build_sha256"
		if err := o.csv.Write(strings.Split(header, ",")); err != nil {
			o.close()
			return nil, err
		}
	}
	if rawPath == "" {
		o.json = json.NewEncoder(os.Stdout)
	} else {
		f, err := os.OpenFile(rawPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
		if err != nil {
			o.close()
			return nil, err
		}
		o.raw = f
		o.json = json.NewEncoder(f)
	}
	return o, nil
}

func (o *runOutput) close() {
	if o.table != nil {
		o.table.Close()
	}
	if o.raw != nil {
		o.raw.Close()
	}
}

func (o *runOutput) append(row runRecord) error {
	if err := o.json.Encode(row); err != nil || o.csv == nil {
		return err
	}
	r, c := row.Result, row.Result.Config
	var delivered, dropped int64
	var maxWait time.Duration
	for _, traffic := range r.Network {
		delivered += traffic.DeliveredBytes
		dropped += traffic.Dropped
		if traffic.MaxWait > maxWait {
			maxWait = traffic.MaxWait
		}
	}
	for _, sweep := range row.Sweeps {
		tps, epochTPS := "", ""
		if r.Status == "ok" {
			tps = number(r.TPS)
			epochTPS = number(r.MeanEpochTPS)
		}
		fields := []string{
			sweep, r.Scheme, c.Dist, row.Load, number(row.OfferedTPS), strconv.Itoa(c.Total), strconv.Itoa(c.Nodes),
			number(c.Window.Seconds()), strconv.Itoa(c.Epochs), strconv.Itoa(r.Committed), tps, epochTPS, number(r.VirtualSeconds),
			strconv.Itoa(r.Planned), strconv.Itoa(r.Offered), strconv.Itoa(r.Admitted), strconv.Itoa(r.Receipted),
			strconv.Itoa(r.RecipientProof), strconv.Itoa(r.Rejected), strconv.Itoa(r.Unresolved),
		}
		for _, latency := range []sim.Latency{r.ReceiptLatency, r.RecipientLatency, r.CommitLatency} {
			fields = append(fields, strconv.Itoa(latency.Samples))
			if latency.Samples == 0 {
				fields = append(fields, "", "", "")
			} else {
				fields = append(fields, number(latency.P50MS), number(latency.P95MS), number(latency.P99MS))
			}
		}
		fields = append(fields,
			strconv.FormatInt(delivered, 10), strconv.FormatInt(dropped, 10), number(float64(maxWait)/float64(time.Millisecond)),
			r.Status, r.Failure, strconv.FormatInt(c.Seed, 10), strconv.Itoa(row.Repeat),
			strconv.FormatInt(row.FirstSeed, 10), strconv.Itoa(row.SeedCount), strconv.Itoa(row.RepeatCount), r.TraceSHA256,
			strconv.Itoa(c.LinkMbps), strconv.FormatBool(c.FullDuplex), strconv.FormatInt(int64(c.LinkQueue), 10), strconv.FormatInt(int64(c.MaxDrain), 10),
			strconv.Itoa(c.CPUWorkers), strconv.Itoa(c.CPUQueue), strconv.FormatInt(c.InitialBalance, 10), strconv.FormatBool(c.Pipeline), strconv.FormatBool(c.PreSettle),
			row.Platform, row.GoVersion, row.Host, row.RunID, row.BuildSHA256,
		)
		if err := o.csv.Write(fields); err != nil {
			return err
		}
	}
	o.csv.Flush()
	return o.csv.Error()
}

func number(v float64) string { return strconv.FormatFloat(v, 'f', 6, 64) }
