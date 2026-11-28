import argparse
import glob
import re
import pandas as pd
import matplotlib.pyplot as plt

# ==============================================================
# 全局样式：论文 TNSM 规范
# ==============================================================
plt.rcParams['font.family'] = 'Times New Roman'
plt.rcParams['font.size'] = 20
plt.rcParams['axes.labelsize'] = 20
plt.rcParams['legend.fontsize']  = 20
plt.rcParams['xtick.labelsize'] = 20
plt.rcParams['ytick.labelsize'] = 20
plt.rcParams['axes.linewidth'] = 0.8
plt.rcParams['grid.linestyle'] = '--'
plt.rcParams['grid.alpha'] = 0.6
plt.rcParams['lines.markersize'] = 8
plt.rcParams['lines.linewidth'] = 1.5
plt.rcParams['axes.unicode_minus'] = False

def extract_alpha(filename):
    """从文件名中提取 alpha 值，例如 balance_concurrency_alpha_1.5.csv -> 1.5"""
    match = re.search(r'alpha_([\d\.]+)\.csv', filename)
    if match:
        return float(match.group(1))
    return None

def main():
    parser = argparse.ArgumentParser(description="Plot Concurrency cumulative finished transactions for different recharge amounts (alpha).")
    parser.add_argument("--pattern", default="balance_concurrency_alpha_*.csv",
                        help="Glob pattern for CSV files (default: balance_concurrency_alpha_*.csv)")
    parser.add_argument("--out", default="concurrency_alpha_comparison.pdf",
                        help="Output PDF filename")
    parser.add_argument("--event-pattern", default="balance_events_concurrency_alpha_*.csv",
                        help="Glob pattern for event CSV files (to add RWA vertical line)")
    args = parser.parse_args()

    # 获取所有匹配的 CSV 文件
    csv_files = glob.glob(args.pattern)
    if not csv_files:
        print(f"No CSV files found matching '{args.pattern}'")
        return

    # 按 alpha 排序
    file_info = [(f, extract_alpha(f)) for f in csv_files]
    file_info = [fi for fi in file_info if fi[1] is not None]
    file_info.sort(key=lambda x: x[1])

    plt.figure(figsize=(10, 6))

    # 用于收集 RWA 事件时间（假设所有实验的充值时间相同）
    rwa_times = set()

    # 绘制每条曲线
    for csv_file, alpha in file_info:
        df = pd.read_csv(csv_file)
        # 只保留 Concurrency 方案的数据
        sub = df[df["scheme"] == "Concurrency"].sort_values("time_s")
        if sub.empty:
            print(f"Warning: no Concurrency data in {csv_file}")
            continue
        # 累计完成交易数取整
        sub["cumulative_finished"] = sub["cumulative_finished"].round().astype(int)

        # 标签显示充值金额 = 3000 * alpha
        recharge_amount = 3000 * alpha
        label = f"α={alpha} (RWA={recharge_amount:.0f})"
        plt.plot(sub["time_s"], sub["cumulative_finished"],
                 marker='o', markersize=6, linewidth=1.5, label=label)

        # 尝试读取对应的事件文件获取 RWA 时间（用于竖线）
        event_pattern = args.event_pattern.replace("*", str(alpha).replace(".", "_"))
        # 更简单的方法：根据文件名推断事件文件
        event_file = csv_file.replace(".csv", "_events.csv")  # 假设事件文件命名规则
        try:
            ev = pd.read_csv(event_file)
            if not ev.empty and "recharge_time_s" in ev.columns:
                times = ev["recharge_time_s"].dropna().unique()
                if len(times) > 0:
                    rwa_times.add(float(times[0]))
        except Exception:
            pass

    # 添加 RWA 竖线（如果有统一时间）
    for t in sorted(rwa_times):
        plt.axvline(t, linestyle="--", linewidth=1.5, color='gray', alpha=0.7, label=f"RWA at t={t}s")

    plt.xlabel("Time (s)")
    plt.ylabel("Cumulative Number of Completed Transactions")
    plt.legend(loc='best', framealpha=0.9, edgecolor='black')
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.tick_params(direction='in')
    plt.tight_layout()
    plt.savefig(args.out, format='pdf', dpi=300, bbox_inches='tight')
    print(f"Saved: {args.out}")

if __name__ == "__main__":
    main()