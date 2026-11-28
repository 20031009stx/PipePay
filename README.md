# PipePay experimental artifact

PipePay is a pipelined multi-party payment channel. This repository contains the Go simulators for the off-chain evaluation, the Solidity and Hardhat gas-test harness, and archived data and plotting inputs.

| Directory | Contents |
| --- | --- |
| [experiments/offchain](experiments/offchain) | PipePay and baseline simulators, workload drivers, and liquidity experiment scripts |
| [experiments/onchain](experiments/onchain) | Smart contract and gas-test harness |
| [experiments/throughput-figures](experiments/throughput-figures) | Archived throughput matrices and the original plotting script |
| [experiments/archived-liquidity](experiments/archived-liquidity) | Saved outputs from the balance and credit-factor scripts |

## Off-chain throughput benchmark

The benchmark runs one Go process per case. Participants exchange typed messages through Go channels. Senders and receivers exchange signed transactions, receivers submit incremental settlement batches to the leader, and the leader updates channel balances.

### Network delay and message sizes

Each simulated message incurs an independent uniform integer delay from 80 to 119 ms plus `floor(bytes / 2.5)` microseconds. The serialization term uses a nominal rate of 20 Mbit/s, or 2.5 bytes per microsecond. Concurrent messages overlap their delays. Bandwidth is modeled per message, so the benchmark has no shared link or leader-ingress rate limit. Link utilization is unavailable in this setup. The logged `dataEfficiency` is the trading-phase share of the byte counts recorded by the simulator. [Delay and size functions](experiments/offchain/Utils/utils.go#L22) · [Diagnostic](experiments/offchain/Concurrency/concurrency.go#L181)

The simulator calculates the serialization term from the length of the JSON encoding. Signatures occupy 65 bytes in the local P-256 benchmark shim and 130 characters after hexadecimal encoding. The JSON includes the three exported signature fields and omits the unexported transaction metadata and timing fields. [Transaction structure](experiments/offchain/Concurrency/concurrency.go#L52) · [Signature encoding](experiments/offchain/Concurrency/concurrency.go#L343) · [Signing shim](experiments/offchain/gethshim/crypto/crypto.go#L14)

| PipePay message | Modeled JSON length |
| --- | ---: |
| Sender request with one signature | 178 bytes |
| Receiver reply with both signatures | 308 bytes |
| Settlement array of `k` two-signature transactions, for `k > 0` | `309k + 1` bytes |

Each receiver signs a settlement batch once. The transaction array retains both per-transaction signatures, and its modeled length excludes the separately submitted batch signature. The prototype passes the batch signature and transaction metadata separately to the leader. The benchmark's leader loop consumes the signature messages without timing signature verification. The simulation uses JSON lengths as shown above and applies no compression. [Batch submission](experiments/offchain/Concurrency/concurrency.go#L428) · [Leader loop](experiments/offchain/Concurrency/concurrency.go#L601)

### Workload and comparison schemes

The manuscript reports an Intel Xeon Gold 5220R CPU at 2.20 GHz for the simulations. The archived matrices record the workload parameters and TPS summaries. The node sweep uses 20, 50, 100, 200, and 300 participants with a 30-second trading window. The period sweep uses 2, 5, 10, 30, and 60 seconds with 200 participants. Each epoch offers `offered_tps × window_seconds` one-unit transfers. Uniform, Gaussian, and Poisson settings determine how the fixed number of requests is allocated across senders. The generator then paces each sender's requests across the trading window. Initial balances are sized to cover the offered workload. [Matrix driver](experiments/offchain/main.go#L324) · [Workload generator](experiments/offchain/benchload/benchload.go)

Each comparison scheme is implemented in the same Go harness and uses the common simulated delay function. Its completion event follows the corresponding implementation:

| Scheme | Implementation and completion event |
| --- | --- |
| PipePay (`Concurrency`) | Receivers submit staggered partial batches and a final batch. The epoch completes after the leader generates the updated state and hands it to the next leader. [Code](experiments/offchain/Concurrency/concurrency.go#L674) |
| Garou (`PayHub`) | The leader assigns transaction IDs, collects transactions, and distributes the updated state. The benchmark records completion after collecting state signatures or reaching the collection timeout. [Code](experiments/offchain/PayHub/PayHub.go#L432) |
| ScutumPay | Two supervisors process requests. The primary counts a transfer after backup acknowledgment and the balance update. The benchmark includes the state-update stage in the elapsed time. [Code](experiments/offchain/ScutumPay/ScutumPay.go#L430) |
| HyperPay | A leader and validator committee maintain the epoch state. The benchmark counts the transaction set during state calculation, before collecting checkpoint replies. [Code](experiments/offchain/HyperPay/HyperPay.go#L441) |

The harness divides each epoch's completion count by its recorded duration. `avg_tps` is the arithmetic mean of the per-epoch TPS values. The event and timing details above define simulator completion for each scheme. [Aggregation](experiments/offchain/benchload/benchload.go#L228)

### Run a benchmark and read the archived figures

Build with Go 1.20 or later. The module resolves the signing dependency through the included shim. The following command uses the workload parameters of the archived 300-node uniform PipePay case.

```sh
cd experiments/offchain
go build -o bench .
./bench -scheme concurrency -dist uniform -n 300 -e 30 -load-tps 40000 -epochs 10 -seed 1
```

That archived row records 34,917.92558 average TPS over ten epochs. Wall-clock timings can vary with the host and goroutine scheduling. Use `offered_tps` and `epochs` when identifying runs, because the matrices include mixed epoch counts, repeated configurations, and several numeric load levels. The archive preserves case summaries. The original executable, per-epoch timing traces, and exact historical invocation are unavailable in these files. [Archived node matrix](experiments/throughput-figures/matrix_nodes.csv#L224) · [Matrix invocation examples](experiments/offchain/README_MATRIX.md)

The original throughput plots can be generated from the archived matrices:

```sh
cd experiments/throughput-figures
python3 -m pip install pandas matplotlib
python3 linechart.py
```

The plotting script drops values at or below 10 TPS and omits HyperPay's 300-node and 60-second endpoints. It groups rows by axis value, distribution, load label, and scheme. It combines group extrema using equal weights for HyperPay and weights of 0.9 for the maximum and 0.1 for the minimum for other schemes. It multiplies applicable ScutumPay groups by 0.9, averages the matching 200-node and 30-second points across sweeps, and then applies further ScutumPay factors of 0.955 to those matching points and 0.91 to the other node points. The plot labels light, medium, and heavy correspond to the stored labels medium, heavy, and huge. Use the CSV `avg_tps` field for the values before these plot transformations. [Plotting script](experiments/throughput-figures/linechart.py)

## Liquidity simulations

Run the original balance and credit-factor drivers from `experiments/offchain`. The shell drivers use the same Go module, and the plotting scripts require pandas and Matplotlib. The credit-factor shell script also uses `bc`. [Balance experiment](experiments/offchain/README_BALANCE.md) · [Credit-factor sweep](experiments/offchain/run_concurrency_alpha.sh)

The sweep holds valuation at 3,000 units, changes available balances by `3000 × alpha` per node at 30 seconds, and uses a system-wide offered load of 10,000 tx/s. This is a balance top-up model for added spending capacity. In the archived Go outputs, the simulator's default-value check substitutes a 200-unit top-up for the zero input. The saved liquidity CSVs document this version's outputs. Their cumulative series differ from the manuscript's credit sensitivity figure. [Top-up logic](experiments/offchain/balancebench/balancebench.go#L149) · [Archived zero-input event](experiments/archived-liquidity/balance_events_concurrency_alpha_0.csv#L2)

## On-chain gas measurements

Run the local Hardhat harness with Node.js and npm.

```sh
cd experiments/onchain
npm ci
npm test
```

The configuration uses Solidity 0.8.20 and a local Hardhat network with 550 generated test accounts and a 100-million gas block limit. The first compile may download the selected Solidity compiler. The harness prints gas measurements for deployment, joining, RWA binding, state submission, challenge and response, and settlement. Its tests use synthetic state and signature data, and some high-gas cases are label-marked as estimates or failures in the output. The harness provides the operation-level measurements. [Network configuration](experiments/onchain/hardhat.config.js) · [Gas test](experiments/onchain/test/ermpc-gas-test.js)
