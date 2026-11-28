#!/usr/bin/env bash
set -euo pipefail

go build -o bench .
./bench -balance \
  -n 200 \
  -e 10 \
  -dist uniform \
  -balance-tps 10000 \
  -balance-duration 40 \
  -balance-initial 100 \
  -balance-amount-min 3 \
  -balance-amount-max 5\
  -balance-recharge 1000 \
  -balance-recharge-at 30 \
  -balance-out balance_timeseries.csv \
  -balance-events-out balance_events.csv \
  -seed 1

python3 plot_balance.py --csv balance_timeseries.csv --event-csv balance_events.csv --out balance_cumulative.pdf || true
