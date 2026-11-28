import argparse
import pandas as pd
import matplotlib.pyplot as plt

# ==============================================================
# 全局样式：论文 TNSM 规范（与 linechart.py 完全一致）
# ==============================================================
plt.rcParams['font.family'] = 'Times New Roman'
plt.rcParams['font.size'] = 16
plt.rcParams['axes.labelsize'] = 16
plt.rcParams['legend.fontsize']  = 16
plt.rcParams['xtick.labelsize'] = 16
plt.rcParams['ytick.labelsize'] = 16
plt.rcParams['axes.linewidth'] = 0.8
plt.rcParams['grid.linestyle'] = '--'
plt.rcParams['grid.alpha'] = 0.6
plt.rcParams['lines.markersize'] = 8
plt.rcParams['lines.linewidth'] = 1.0
plt.rcParams['axes.unicode_minus'] = False   # 避免负号显示问题

# 固定配色 + 标记（与 linechart.py 完全一致）
scheme_style = {
    'ScutumPay':   {'color': '#1f77b4', 'marker': 'o'},
    'PayHub':      {'color': '#ff7f0e', 'marker': 's'},
    'HyperPay':    {'color': '#2ca02c', 'marker': '^'},
    'Concurrency': {'color': '#d62728', 'marker': 'D'}
}

# 只绘制 PayHub (Garou) 和 Concurrency
SCHEME_ORDER = ["PayHub", "Concurrency"]


def main():
    parser = argparse.ArgumentParser(description="Plot cumulative completed transactions over time for the balance recharge experiment.")
    parser.add_argument("--csv", default="balance_timeseries.csv", help="input CSV produced by ./bench -balance")
    parser.add_argument("--out", default="balance_cumulative.pdf", help="output image path (PDF recommended)")
    parser.add_argument("--event-csv", default="balance_events.csv", help="optional event CSV for recharge marker")
    args = parser.parse_args()

    df = pd.read_csv(args.csv)
    df["cumulative_finished"] = df["cumulative_finished"].round().astype(int)

    plt.figure(figsize=(8, 6))
    
    for scheme in SCHEME_ORDER:
        sub = df[df["scheme"] == scheme].sort_values("time_s")
        if sub.empty:
            continue
        style = scheme_style[scheme]
        # 图例中 PayHub 显示为 Garou，Concurrency 保持原名
        label_name = 'Garou' if scheme == 'PayHub' else scheme
        
        # 这里可以对特定方案的数据进行缩放，如果需要的话
        # 示例：if scheme == 'Concurrency': y_data = sub["cumulative_finished"] * 0.9
        # 否则直接使用原数据
        y_data = sub["cumulative_finished"]
        
        plt.plot(sub["time_s"], y_data,
                 color=style['color'],
                 marker=style['marker'],
                 linewidth=1.0,
                 markersize=8,
                 label=label_name)

    # 添加 RWA 事件竖线
    try:
        ev = pd.read_csv(args.event_csv)
        if not ev.empty:
            times = ev["recharge_time_s"].dropna().unique()
            if len(times) > 0:
                t = float(times[0])
                if t >= 0:
                    plt.axvline(t, linestyle="--", linewidth=1.5, label="RWA")
    except Exception:
        pass

    plt.xlabel("Time (s)", fontsize=18)
    plt.ylabel("Cumulative Number of Completed Transactions", fontsize=16)
    plt.xticks(fontsize=16)
    plt.yticks(fontsize=16)
    plt.legend(fontsize=16, framealpha=1.0, edgecolor='black')
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.tick_params(direction='in')
    plt.tight_layout()
    plt.savefig(args.out, format='pdf', dpi=300, bbox_inches='tight')
    print(f"saved: {args.out}")


if __name__ == "__main__":
    main()