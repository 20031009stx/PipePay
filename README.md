# PipePay

PipePay lets participants exchange signed payments for one epoch while the outgoing leader settles the previous epoch. The [off-chain benchmark](experiments/offchain) compares four Go implementations in one discrete-event simulator. [Earlier source excerpts](experiments/legacy) are retained for reference. Use the benchmark below for the revised throughput and latency evaluation.

## Reproduce the evaluation

The benchmark uses the Go standard library. The reported runs used Go 1.23.7 on Linux/amd64 with an Intel Xeon Gold 5220R CPU at 2.20 GHz. Plotting requires Python 3.9+ and Matplotlib 3.6+. From the repository root, test the implementations and try a small two-epoch case.

```bash
cd experiments/offchain
go test ./...
go vet ./...
go run . -scheme all -dist uniform -n 6 -e 1 -total 12 -epochs 2
```

For the full matrix, use the paper script. It explicitly sets the workloads, seeds, repetitions and epochs. The generic CLI also supports other experiment sizes. Use a new output path for each invocation. The full run is compute-intensive because the program performs real signature checks and sends each modeled broadcast to its recipients.

```bash
./run_paper.sh results/throughput.csv
python3 -m pip install 'matplotlib>=3.6'
python3 paper.py results/throughput.csv --out results/paper
```

The script writes a CSV and a companion JSONL file. The latter retains per-epoch counts, timestamps, CPU work, rejection reasons and message-class traffic. The analysis checks run status, grid coverage, host and build consistency, trace matching, count identities and throughput denominators. The analysis expects the paper settings, complete runs, no link drops and matched sample counts. The analysis script writes six vector PDFs and `summary.csv` to the output directory. With an existing server CSV, run only the analysis command.

* `performance_summary_nodes.pdf` and `performance_summary_period.pdf` show committed TPS by node count and epoch duration.
* `latency_summary_nodes.pdf` and `latency_summary_period.pdf` show P95 off-chain commitment latency in seconds for the same workloads. Each row fixes the offered rate. Each column fixes the sender distribution.
* `latency_percentiles.pdf` compares P50, P95 and P99 at 300 nodes, 30-second epochs and 5,000 uniform offers/s. The supplementary `latency_stages_period.pdf` shows P95 by epoch duration at 200 nodes under the same load. In both figures, payer receipts and payee proofs use logarithmic millisecond axes. Commitment uses a linear axis in seconds. Open diamonds in the payer panel keep overlapping PipePay and HyperPay samples visible.
* `summary.csv` includes the plotted means and sample standard deviations, rejection rates, delivered bytes and queueing statistics. The plots use Times New Roman when available and fall back to another serif font.

For exploratory settings, inspect the raw output and use the general plotter.

```bash
python3 plot_throughput.py results/throughput.csv --sweep nodes --metric receipt-p95 --out results/receipt.pdf
python3 plot_throughput.py results/throughput.csv --sweep period --metric commit-p95 --out results/commit.pdf
TRACE_CSV="$PWD/results/throughput.csv" go test ./sim -run TestReplayWorkloads -count=1 -v
```

The optional replay test regenerates the offered payments and compares SHA-256 hashes without running protocol work. The published entry point is limited to throughput and latency. The original server executable also included an independent liquidity mode. Build hashes identify binaries within a campaign. CPU service times depend on machine performance and concurrent host activity, so reruns can produce different timings.

## Paired design

| Setting | Value |
|---|---|
| Participants at 30 s per window | 20, 50, 100, 200, 300 |
| Window lengths at 200 participants | 2, 5, 10, 30, 60 s |
| Aggregate offers per second of open window | 1,000, 3,000, 5,000 |
| Sender allocation | Uniform, Gaussian, Poisson |
| Replication | Seeds 1–5, once each, five epochs per run |
| Link capacity and propagation | 20 Mbit/s per direction for each node pair, uniform integer delay of 80–119 ms |
| Queue settings | One worker per node, 8,192 pending tasks for new work admission, 2 s maximum link wait, 120 s epoch drain limit |

The (200, 30 s) intersection appears in both sweeps with identical run IDs. There are 9 unique size/window combinations × 3 loads × 3 allocations × 4 protocols × 5 seeds = 1,620 runs, 1,800 CSV rows and 405 distinct workloads. The regenerated traces use the same endpoints, unit amounts and offsets from the opening of each window for all four protocols. Only PipePay starts the next window while the previous one is settling. Protocols can therefore differ in elapsed time between window openings.

For total volume N per window, every participant starts with 5N + 1 units. The current PipePay hub is excluded from both endpoint pools in all protocols. The generator spreads each sender's offers evenly with a random initial phase and selects a uniform eligible recipient other than the sender. Uniform weights split the fixed total as evenly as possible. With mean μ = N/(n−1), Gaussian weights use standard deviation max(0.5μ, 1), clipped at zero. The Poisson generator uses a rounded nonnegative normal approximation with variance μ when μ ≥ 30. Weights are normalized to a fixed total. These distributions describe sender shares, not interarrival times.

## What counts as a commit

| Prototype | Modeled work and stopping point |
|---|---|
| [PipePay](experiments/offchain/protocols/pipepay.go) | The receiver countersigns, submits staggered early batches and sends remaining records at close. The successor verifies and installs the signed checkpoint. |
| [ScutumPay](experiments/offchain/protocols/scutum.go) | Two supervisors synchronize independent replicas. The primary sends status to each ordinary member and signed feedback to the endpoints. Commitment follows reconciliation and signed acknowledgements from the members. |
| [Garou](experiments/offchain/protocols/garou.go) | Leader-issued signed IDs, reservations, bilateral signatures and per-member Merkle roots precede certificate verification by all participants. |
| [HyperPay](experiments/offchain/protocols/hyperpay.go) | A stable committee of c = max(3, ceil(n/10)) processes checkpoints. Commitment requires floor((c−1)/3)+1 verifier votes following replay. Epoch completion also includes state dissemination. |

These are normal paths in an established, fixed-membership channel. The timing excludes channel opening, application service delivery, failures, on-chain closing and RWA credit. All protocols share P-256 ECDSA and SHA-256. The simulator charges elapsed service time for local work to the relevant virtual worker and reconciles each checkpoint against independent accounting over unique commits.

## Measurements

* **Throughput** is the count of unique committed payments divided by virtual time from first opening to final epoch completion, including the final drain. Use `avg_tps`. The supplementary `mean_epoch_tps` averages epoch ratios and can count overlapping time twice.
* **Latency** starts at the scheduled offer and ends at payer receipt verification, payee proof availability or off-chain commitment. Histograms round up to 1 ms through 10 s and 10 ms thereafter. P50, P95 and P99 are nearest-rank percentiles within each run. Average each percentile over seeds. Rejections have no commit sample. Off-chain commitment does not measure on-chain finality.
* **Dispersion** is shown as one sample standard deviation on either side of the mean of five per-seed rates or per-seed percentiles. Some error bars fit inside the markers. Failed runs retain a reason and have blank throughput. A zero unresolved count at the end says nothing about earlier queue lengths.
* **Traffic** counts uncompressed JSON bytes on every directed inter-node transmission, including separate copies of broadcasts and control traffic. Local delivery is free. A 64-byte signature occupies 88 Base64 characters. In the 300-participant, 30 s, 5,000/s case, possible field widths yield 223–232 bytes for the request and 309–318 for the countersigned reply. Each batch carries both signatures on each record plus the signed batch header and Merkle root. See the [wire-size test](experiments/offchain/protocols/wire_test.go).
* **Network load** uses delivered payload bytes D and virtual run duration t. Report D/commits and 8D/(10⁶t) Mbit/s across all links. Divide the latter by 20n(n−1) to normalize by total modeled capacity. This includes idle links and any asynchronous deliveries logged after the checkpoint. It cannot measure a specific link's utilization or a host NIC. The simulator serializes messages in enqueue order per direction, then adds propagation. A wait of w ms at 20 Mbit/s corresponds to 2,500w bytes of work ahead. There is no shared interface limit.
* **Pending payments at window close** can be inferred in selected uniform, zero-rejection PipePay cases. Each batch of payments for a window commits at a single checkpoint. If that checkpoint were pending at the next close, all payments offered in its first two seconds would have latency at least 2e−2 seconds. When those offers exceed 1% of the entire run and P99 is below that threshold, the preceding window has committed. The current window still awaits its checkpoint. The optional summary field is blank when this argument is insufficient. It describes application-level pending payments, not the CPU queue.
