# Balance depletion and recharge experiment

This mode tests ScutumPay, Concurrency, PayHub and HyperPay under an offered load of 10000 TPS with sender-side balance checking.

Default experiment semantics:

- Initial balance per node: 100
- Transaction amount: uniformly random integer in [3, 5]
- A transaction is valid only if the sender has enough available balance.
- When a valid transaction is accepted, the sender-side available balance is deducted immediately.
- By default, the receiver is not credited as spendable balance (`-balance-credit-receiver=false`). This models liquidity depletion and produces a visible saturation plateau. If receiver credit is enabled, total spendable money is conserved and a global saturation plateau may not appear.
- A common recharge event adds 200 to every node at `-balance-recharge-at` seconds. Set `-balance-recharge-at -1` to trigger recharge automatically after no new completed transactions for `-balance-saturation-window` seconds.
- Concurrency uses the uniform settlement rule: every node has a deterministic uniformly staggered settlement offset in a cycle of length `-e` seconds.

Run:

```bash
go build -o bench .
./bench -balance -n 200 -e 30 -balance-tps 10000 -balance-duration 40 -balance-recharge-at 10 -balance-out balance_timeseries.csv -balance-events-out balance_events.csv
```

Plot:

```bash
python3 plot_balance.py --csv balance_timeseries.csv --event-csv balance_events.csv --out balance_cumulative.png
```

Important flags:

```text
-balance-schemes all | scutumpay,concurrency,payhub,hyperpay
-balance-tps 10000
-balance-duration 40
-balance-initial 100
-balance-amount-min 3
-balance-amount-max 5
-balance-recharge 200
-balance-recharge-at 10
-balance-credit-receiver=false
```
