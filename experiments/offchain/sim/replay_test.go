package sim

import (
	"encoding/csv"
	"io"
	"os"
	"strconv"
	"testing"
	"time"
)

// Use the real scheduler and hashing code, without running protocol work.
// This checks only payment identities and within-window offer times.
type traceOnly struct{}

func (traceOnly) Name() string           { return "trace-only" }
func (traceOnly) Start(*Epoch)           {}
func (traceOnly) Submit(*Epoch, Payment) {}
func (traceOnly) Close(e *Epoch) {
	e.RecordBalances(e.engine.balances)
	e.Done()
}

func TestReplayWorkloads(t *testing.T) {
	path := os.Getenv("TRACE_CSV")
	if path == "" {
		t.Skip("set TRACE_CSV to the absolute path of the benchmark CSV")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	reader := csv.NewReader(f)
	header, err := reader.Read()
	if err != nil {
		t.Fatal(err)
	}
	columns := map[string]int{}
	for i, k := range header {
		columns[k] = i
	}
	for _, k := range []string{"n", "e", "epochs", "total_tx_per_epoch", "distribution", "seed", "trace_sha256"} {
		if _, ok := columns[k]; !ok {
			t.Fatalf("missing %s", k)
		}
	}
	seen := map[Config]string{}
	for {
		row, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		number := func(key string) int {
			i, err := strconv.Atoi(row[columns[key]])
			if err != nil {
				t.Fatal(err)
			}
			return i
		}
		window, err := time.ParseDuration(row[columns["e"]] + "s")
		if err != nil {
			t.Fatal(err)
		}
		cfg := Config{Nodes: number("n"), Window: window, Epochs: number("epochs"), Total: number("total_tx_per_epoch"),
			Seed: int64(number("seed")), Dist: row[columns["distribution"]], LinkMbps: 20, CPUWorkers: 1, MaxDrain: time.Minute}
		if _, ok := seen[cfg]; !ok {
			result, err := Run(cfg, traceOnly{})
			if err != nil {
				t.Fatal(err)
			}
			if result.Status != "ok" {
				t.Fatal(result.Failure)
			}
			seen[cfg] = result.TraceSHA256
		}
		if got, want := seen[cfg], row[columns["trace_sha256"]]; got != want {
			t.Fatalf("mismatch for %+v: %s vs %s", cfg, got, want)
		}
	}
	if len(seen) == 0 {
		t.Fatal("no traces")
	}
	t.Logf("reproduced %d distinct workloads", len(seen))
}
