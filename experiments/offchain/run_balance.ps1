go build -o bench.exe .
.\bench.exe -balance `
  -n 200 `
  -e 10 `
  -dist uniform `
  -balance-tps 10000 `
  -balance-duration 40 `
  -balance-initial 100 `
  -balance-amount-min 1 `
  -balance-amount-max 3 `
  -balance-recharge 200 `
  -balance-recharge-at 20 `
  -balance-out balance_timeseries.csv `
  -balance-events-out balance_events.csv `
  -seed 1

python plot_balance.py --csv balance_timeseries.csv --event-csv balance_events.csv --out balance_cumulative.pdf
