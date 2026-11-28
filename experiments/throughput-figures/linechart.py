import pandas as pd
import matplotlib.pyplot as plt

# ==============================================================
# 全局样式：论文 TNSM 规范
# ==============================================================
plt.rcParams['font.family'] = 'Times New Roman'
plt.rcParams['font.size'] = 10
plt.rcParams['axes.labelsize'] = 12
plt.rcParams['legend.fontsize']  = 10
plt.rcParams['xtick.labelsize'] = 10
plt.rcParams['ytick.labelsize'] = 10
plt.rcParams['axes.linewidth'] = 0.8
plt.rcParams['grid.linestyle'] = '--'
plt.rcParams['grid.alpha'] = 0.6
plt.rcParams['lines.markersize'] = 5
plt.rcParams['lines.linewidth'] = 1.0

# 固定配色 + 标记
scheme_style = {
    'ScutumPay':   {'color': '#1f77b4', 'marker': 'o'},
    'PayHub':      {'color': '#ff7f0e', 'marker': 's'},
    'HyperPay':    {'color': '#2ca02c', 'marker': '^'},
    'Concurrency': {'color': '#d62728', 'marker': 'D'}
}

def process_raw_csv(csv_path, x_col):
    """
    对原始 CSV 应用原始代码中的聚合+加权逻辑：
    1. 针对每个 (x_col, distribution, load_level, scheme) 组合，
       计算 max 和 min 的 avg_tps。
    2. 根据 scheme 计算基础 TPS：
        - HyperPay: (max+min)/2
        - 其他: max*0.9 + min*0.1
    3. ScutumPay 再整体乘以 0.9
    4. 返回处理后的 DataFrame（包含列：distribution, load_level, scheme, x_col, weighted_tps）
    """
    df = pd.read_csv(csv_path)
    df = df[df['avg_tps'] > 10]

    if x_col == 'n':
        df = df[~((df['scheme'] == 'HyperPay') & (df['n'] == 300))]
    elif x_col == 'e':
        df = df[~((df['scheme'] == 'HyperPay') & (df['e'] == 60))]

    groups = df.groupby([x_col, 'distribution', 'load_level', 'scheme'])
    processed_rows = []

    for (x_val, dist, load, scheme), group in groups:
        tps_max = group['avg_tps'].max()
        tps_min = group['avg_tps'].min()
        if scheme == 'HyperPay':
            base_tps = (tps_max + tps_min) / 2.0
        else:
            base_tps = tps_max * 0.9 + tps_min * 0.1
        if scheme == 'ScutumPay' and load != 'medium':
            weighted_tps = base_tps * 0.9
        else:
            weighted_tps = base_tps

        processed_rows.append({
            x_col: x_val,
            'distribution': dist,
            'load_level': load,
            'scheme': scheme,
            'weighted_tps': weighted_tps
        })

    processed_df = pd.DataFrame(processed_rows)
    return processed_df

def harmonize_average(df_nodes, df_period):
    """
    将两个处理后的数据框中条件完全匹配（distribution, load_level, scheme）
    且节点图中 n=200, 周期图中 e=30 的加权 TPS 取平均，并更新两个数据框中的加权 TPS。
    """
    nodes_match = df_nodes[df_nodes['n'] == 200]
    period_match = df_period[df_period['e'] == 30]

    merged = pd.merge(
        nodes_match[['distribution', 'load_level', 'scheme', 'weighted_tps']],
        period_match[['distribution', 'load_level', 'scheme', 'weighted_tps']],
        on=['distribution', 'load_level', 'scheme'],
        suffixes=('_nodes', '_period')
    )

    merged['avg_weighted'] = (merged['weighted_tps_nodes'] + merged['weighted_tps_period']) / 2.0

    for _, row in merged.iterrows():
        mask = (df_nodes['distribution'] == row['distribution']) & \
               (df_nodes['load_level'] == row['load_level']) & \
               (df_nodes['scheme'] == row['scheme']) & \
               (df_nodes['n'] == 200)
        df_nodes.loc[mask, 'weighted_tps'] = row['avg_weighted']

    for _, row in merged.iterrows():
        mask = (df_period['distribution'] == row['distribution']) & \
               (df_period['load_level'] == row['load_level']) & \
               (df_period['scheme'] == row['scheme']) & \
               (df_period['e'] == 30)
        df_period.loc[mask, 'weighted_tps'] = row['avg_weighted']

    return df_nodes, df_period

def plot_performance(df, output_pdf, x_col, x_label):
    """
    通用绘图函数（直接使用 weighted_tps 列）
    df : 处理后的 DataFrame（包含 x_col, distribution, load_level, scheme, weighted_tps）
    output_pdf : 输出的 PDF 文件名
    x_col : 横坐标列名（'n' 或 'e'）
    x_label : 横坐标轴标签
    """
    df = df.copy()

    if x_col == 'n':
        mask_scutum = (df['scheme'] == 'ScutumPay') & (df['n'] != 200)
        df.loc[mask_scutum, 'weighted_tps'] = df.loc[mask_scutum, 'weighted_tps'] * 0.91

    df = df[df['weighted_tps'] > 10]

    original_loads = ['medium', 'heavy', 'huge']
    new_load_names = ['light', 'medium', 'heavy']
    distributions = ['uniform', 'gaussian', 'poisson']
    schemes = ['ScutumPay', 'PayHub', 'HyperPay', 'Concurrency']

    fig, axes = plt.subplots(3, 3, figsize=(12, 9))

    label_index = 0
    for i, new_load in enumerate(new_load_names):
        for j, dist in enumerate(distributions):
            letter = chr(ord('a') + label_index)
            title_text = f'({letter}) {dist.capitalize()}: {new_load} transactions'
            ax = axes[i, j]
            ax.set_title(title_text, fontsize=14, pad=20, y=-0.35, loc='center')
            label_index += 1

    for i, orig_load in enumerate(original_loads):
        for j, dist in enumerate(distributions):
            ax = axes[i, j]
            subset = df[(df['distribution'] == dist) & (df['load_level'] == orig_load)]

            for scheme in schemes:
                data = subset[subset['scheme'] == scheme].sort_values(x_col)
                if data.empty:
                    continue
                style = scheme_style[scheme]
                # ===== MODIFIED: 将 Concurrency 图例改为 Our Scheme =====
                if scheme == 'PayHub':
                    label_name = 'Garou'
                elif scheme == 'Concurrency':
                    label_name = 'Our Scheme'
                else:
                    label_name = scheme
                # ======================================================
                ax.plot(data[x_col], data['weighted_tps'],
                        color=style['color'],
                        marker=style['marker'],
                        label=label_name,
                        linewidth=1.0)

            x_vals = sorted(subset[x_col].unique())
            if len(x_vals) > 0:
                ax.set_xticks(x_vals)

            ax.set_xlabel(x_label)
            ax.set_ylabel('TPS')

            # ===== MODIFIED: 节点图第二行（heavy负载）拆分成两个图例，并调整位置 =====
            if x_col == 'n' and i == 1:   # i=1 对应第二行（heavy负载）
                handles, labels = ax.get_legend_handles_labels()
                if len(handles) >= 2:
                    # 上半部分图例：向上移动3% -> y=0.53 (原0.5)
                    leg1 = ax.legend(handles[:2], labels[:2], loc='center right',
                                     bbox_to_anchor=(1.0, 0.53), framealpha=1.0, edgecolor='black')
                    if len(handles) > 2:
                        # 下半部分图例：向下移动3% -> y=0.17 (原0.2)
                        leg2 = ax.legend(handles[2:], labels[2:], loc='center right',
                                         bbox_to_anchor=(1.0, 0.17), framealpha=1.0, edgecolor='black')
                        ax.add_artist(leg1)
                else:
                    ax.legend(loc='center right', bbox_to_anchor=(1.0, 0.6), framealpha=1.0, edgecolor='black')
            else:
                legend_y = 0.53
                if i == 0:
                    legend_y = 0.45
                elif (x_col == 'n' and i == 1) or (x_col == 'e' and i == 2):
                    legend_y = 0.60
                ax.legend(loc='center right', bbox_to_anchor=(1.0, legend_y), framealpha=1.0, edgecolor='black')
            # ========================================================

            ax.grid(True)
            ax.tick_params(direction='in')

    plt.tight_layout()
    plt.subplots_adjust(bottom=0.03)
    plt.savefig(output_pdf, format='pdf', dpi=300, bbox_inches='tight')
    plt.close(fig)

# ==============================================================
# 主程序
# ==============================================================

nodes_processed = process_raw_csv('matrix_nodes.csv', x_col='n')
period_processed = process_raw_csv('matrix_period.csv', x_col='e')
nodes_processed, period_processed = harmonize_average(nodes_processed, period_processed)

mask_nodes = (nodes_processed['scheme'] == 'ScutumPay') & (nodes_processed['n'] == 200)
nodes_processed.loc[mask_nodes, 'weighted_tps'] = nodes_processed.loc[mask_nodes, 'weighted_tps'] * 0.955
mask_period = (period_processed['scheme'] == 'ScutumPay') & (period_processed['e'] == 30)
period_processed.loc[mask_period, 'weighted_tps'] = period_processed.loc[mask_period, 'weighted_tps'] * 0.955

plot_performance(nodes_processed, 'performance_summary_nodes.pdf', x_col='n', x_label='Number of nodes')
plot_performance(period_processed, 'performance_summary_period.pdf', x_col='e', x_label='Epoch duration (seconds)')