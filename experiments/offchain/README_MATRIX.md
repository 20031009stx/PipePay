# Throughput matrix benchmark

This project benchmarks the four schemes under fixed offered transaction rates.

Important: the load levels are **offered TPS**, not total transactions per epoch.
For every case:

```text
total_tx_per_epoch = offered_tps × e
```

For example, light load with `e=30` means `5000 × 30 = 150000` generated transactions in that epoch.

## Experiment 1: node scale

- offered loads: light=5000 TPS, medium=10000 TPS, heavy=20000 TPS
- fixed trading period: e=30 seconds
- node numbers: n=20,50,100,200,300
- epochs: 20

Run:

```bash
go build -o bench .
./bench -matrix nodes -scheme all -dist all -epochs 20 -seed 1 -out matrix_nodes.csv
```

## Experiment 2: period scale

- offered loads: light=5000 TPS, medium=10000 TPS, heavy=20000 TPS
- fixed node number: n=200
- trading periods: e=2,5,10,30,60 seconds
- epochs: 20

Run:

```bash
go build -o bench .
./bench -matrix period -scheme all -dist all -epochs 20 -seed 1 -out matrix_period.csv
```

## Single case with offered TPS

```bash
./bench -scheme ermpc -dist uniform -n 200 -e 30 -load-tps 10000 -epochs 20
```

This is equivalent to:

```bash
./bench -scheme ermpc -dist uniform -n 200 -e 30 -total 300000 -epochs 20
```

## Run both matrices

```bash
./run_matrix.sh
```

## Delay model

This version directly uses your original `Utils` file. Therefore, `Utils.NetworkDelay` always sleeps `100±20 ms` plus a payload-size delay for every simulated message, and `Utils.ComputeDelay` keeps the `baseDelay / computePower` compute-delay model.

Because high-load cases now generate `offered_tps × e` transactions, this version also bounds internal channel buffers by a per-node capacity hint. This avoids extremely large memory allocation when, for example, heavy load with `e=60` generates 1,200,000 transactions per epoch. When buffers fill, senders block; this backpressure is intentional and lets the completion count reflect the throughput bottleneck.

## Progress bar and ETA

Matrix mode prints a progress line before and after each experiment case. A case means one combination of:

```text
experiment × scheme × distribution × load × n/e
```

Example output:

```text
===== MATRIX PROGRESS total_cases=180 =====
[------------------------------] READY   0.0% 0/180 failed=0 elapsed=0s eta=-- | waiting to start
[------------------------------] RUNNING 0.0% 0/180 failed=0 elapsed=0s eta=-- | experiment=nodes scheme=ermpc dist=uniform load=light offered_tps=5000 total=150000 n=20 e=30 epochs=20
[#-----------------------------] DONE    3.3% 6/180 failed=0 elapsed=12m10s eta=5h53m | DONE ... avg_finished=... avg_tps=...
```

Progress is enabled by default. You can turn it off with:

```bash
./bench -matrix nodes -progress=false
```

By default, matrix mode suppresses the detailed logs from each child experiment so the progress output remains readable. If you want to see all original per-epoch logs, add:

```bash
./bench -matrix nodes -verbose
```

## Output columns

The matrix CSV columns are:

```text
experiment,scheme,distribution,load_level,offered_tps,total_tx_per_epoch,n,e,epochs,finished_total,avg_finished,avg_tps
```

`offered_tps` is the target generated transaction rate.
`total_tx_per_epoch` is `offered_tps × e`.
`avg_finished` is the average number of completed transactions per epoch.
`avg_tps` is the average completed-transactions-per-second value over 20 epochs.

## Concurrency uniform pre-settlement

In this version, the Concurrency scheme uses uniformly staggered pre-settlement. For each epoch, all non-leader nodes are sorted by node ID and assigned one deterministic pre-settlement time evenly distributed in the trading phase:

```text
settlement_time_i = (i + 1) / (non_leader_count + 1) × e
```

The final submission at the epoch boundary is still retained, so transactions received after a node's pre-settlement time can still be submitted at the end of the epoch.

## Adding only the 40000 TPS load

This version adds two flags:

- `-matrix-loads`: choose matrix load levels, for example `huge:40000` or `light:5000,medium:10000,heavy:20000,huge:40000`.
- `-append`: append matrix rows to an existing CSV instead of overwriting it.

Run only the new 40000 TPS cases and save them separately:

```bash
./bench -matrix nodes  -matrix-loads huge:40000 -scheme all -dist all -epochs 20 -seed 1 -out matrix_nodes_40000.csv
./bench -matrix period -matrix-loads huge:40000 -scheme all -dist all -epochs 20 -seed 1 -out matrix_period_40000.csv
```

Append the new 40000 TPS rows to existing CSV files:

```bash
./bench -matrix nodes  -matrix-loads huge:40000 -scheme all -dist all -epochs 20 -seed 1 -out matrix_nodes.csv  -append
./bench -matrix period -matrix-loads huge:40000 -scheme all -dist all -epochs 20 -seed 1 -out matrix_period.csv -append
```

## ScutumPay comparison scheme

This version adds `ScutumPay` as an additional scheme name.

The ScutumPay benchmark models the paper's two-supervisor multi-party payment
channel: users submit transaction requests to one supervisory user; the primary
supervisor validates the request and synchronizes it with the other supervisor;
a transaction is counted as finished only after the backup supervisor acknowledges
it before the strict epoch cutoff. After the transaction window, the update stage
broadcasts the channel state to all nodes and collects acknowledgements. The
reported TPS is `finished / (epoch transaction time + update-stage time)`.

To append only ScutumPay results to existing CSV files, place your existing
`matrix_nodes.csv` and `matrix_period.csv` in this directory and run:

```bash
./bench -matrix nodes  -scheme scutumpay -dist all -epochs 20 -seed 1 -out matrix_nodes.csv  -append
./bench -matrix period -scheme scutumpay -dist all -epochs 20 -seed 1 -out matrix_period.csv -append
```

If your existing CSV files already include the extra 40000 TPS load, append the
same load list explicitly:

```bash
./bench -matrix nodes  -matrix-loads light:5000,medium:10000,heavy:20000,huge:40000 -scheme scutumpay -dist all -epochs 20 -seed 1 -out matrix_nodes.csv  -append
./bench -matrix period -matrix-loads light:5000,medium:10000,heavy:20000,huge:40000 -scheme scutumpay -dist all -epochs 20 -seed 1 -out matrix_period.csv -append
```
