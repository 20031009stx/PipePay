#!/usr/bin/env bash
set -euo pipefail

# 编译一次
go build -o bench .

# 定义 alpha 值列表（即乘数），实际充值金额 = 3000 * alpha
alphas=(0 0.2 0.4 0.6 0.8 1.0)

# 固定其他参数
n=200
e=10
dist="uniform"
tps=10000
duration=40
initial=100
amount_min=3
amount_max=5
recharge_at=30
seed=1

# 为每个 alpha 运行一次实验，输出带标识的 CSV 文件
for alpha in "${alphas[@]}"; do
    # 计算充值金额（整数）
    recharge=$(echo "3000 * $alpha" | bc | cut -d. -f1)
    if [[ $recharge -lt 1 ]]; then
        recharge=0
    fi
    echo "Running alpha=$alpha, recharge=$recharge"

    out_csv="balance_concurrency_alpha_${alpha}.csv"
    events_csv="balance_events_concurrency_alpha_${alpha}.csv"

    ./bench -balance \
        -n $n \
        -e $e \
        -dist $dist \
        -balance-tps $tps \
        -balance-duration $duration \
        -balance-initial $initial \
        -balance-amount-min $amount_min \
        -balance-amount-max $amount_max \
        -balance-recharge $recharge \
        -balance-recharge-at $recharge_at \
        -balance-out $out_csv \
        -balance-events-out $events_csv \
        -seed $seed

    echo "Saved: $out_csv"
done

echo "All experiments completed."