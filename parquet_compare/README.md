# parquet_compare

对比两份 parquet 数据是否一致：**原始代码产出的数据作为金标（golden），修改后代码产出的数据作为候选（candidate）**，逐文件、逐列、逐行、逐单元格校验。

默认只依赖 `pyarrow`，流式读取，内存占用只与 `--batch-size` 有关；大数据场景可用数据集级对齐（`--align key/multiset`，额外需要可选依赖 `duckdb`）。

## 快速开始

```bash
# 1) 安装依赖（一次即可）
pip install pyarrow

# 2) 对比两个目录（递归匹配 *.parquet，按相对路径一一对应）
python -m parquet_compare D:/data/stage_old D:/data/stage_new

# 3) 输出 JSON 报告给 CI / 留档
python -m parquet_compare D:/data/stage_old D:/data/stage_new --json reports/compare.json

# 4) 特定场景
python -m parquet_compare a.parquet b.parquet --float-tol 1e-9        # 浮点容差
python -m parquet_compare old new --ignore-columns row_id,ingest_ts   # 忽略易变列
python -m parquet_compare old new --ignore-column-order               # 列顺序不同但值一致
python -m parquet_compare old new --type-mode lossless                # string 与 large_string 视为同类
python -m parquet_compare old new --max-samples 100 --quiet

# 5) 大数据场景：行顺序 / 文件切分可能变化时，按数据集比（需要 pip install duckdb）
python -m parquet_compare old new --align multiset                    # 行多重集：忽略行序、文件切分
python -m parquet_compare old new --align key --key-cols id,dt        # 主键对齐：定位到具体主键
python -m parquet_compare old new --workers 8 --duckdb-memory 4GB     # 并行文件对 + DuckDB 内存上限
```

退出码：`0` 完全一致 / `1` 存在差异 / `2` 参数或 IO 错误。可直接用于 CI 门禁。

## 图形界面（DSH 桌面面板）

当前 profile 已安装 `@local/dsh-parquet-compare-ui` bundle：左侧栏全局面板图标区（与“插件”“自动化任务”同一排）会多一个“数据对比”图标，点开即主面板，输入金标/候选路径后点“开始对比”，可查看汇总、差异样本并下载 JSON 报告。若图标未出现，刷新页面一次。

试用数据：工作区 `demo-parquet/golden` 与 `demo-parquet/candidate`（内含 1 处值差异 + 1 处 int32/int64 类型差异）。

## 对比内容

| 层级 | 检查项 | 是否可关闭 |
|---|---|---|
| 文件集合 | 缺失文件、多余文件（按相对路径） | 否（缺失/多余即不一致） |
| schema | 列名、**列顺序**、**Arrow 字段类型**（int32≠int64、timestamp 时区/单位、decimal 精度、string/large_string…）、可空性 nullable | `--ignore-column-order`、`--ignore-nullability`、`--type-mode lossless` |
| 行 | 行数 | 否 |
| 单元格 | 值逐行逐列比较；null 与值分开计数；NaN 默认视为相等；浮点可选绝对容差 | `--float-tol`、`--no-nan-equal`、`--ignore-columns` |

**类型不一致的列只报 schema 差异、不做值比较**，避免类型问题被大量值差异淹没。列顺序默认严格（改代码导致列重排也算不一致）。

## 大数据 / 海量数据场景

| 能力 | 说明 | 怎么用 |
|---|---|---|
| 三种对齐粒度 | `position` 按文件/位置（默认）；`multiset` 按行多重集；`key` 按主键对齐。后两者是**数据集级**对比，忽略文件切分方式与行顺序 | `--align multiset`、`--align key --key-cols id,dt` |
| 流式 + 向量化 | 按 batch 读、pyarrow compute 比较，内存不随总行数增长 | `--batch-size` |
| 字节级快速路径 | 字节完全相同的文件直接跳过解码（多读一遍做哈希，省解压+比较 CPU），默认开启 | `--no-fast-path` 关闭 |
| 文件对并行 | position 模式下多文件并行比较（pyarrow 计算释放 GIL） | `--workers N`（0=自动） |
| DuckDB 大数据对齐 | key 模式 full join、multiset 模式 EXCEPT ALL，由 DuckDB 负责并行与落盘 | 需要 `pip install duckdb`；内存/临时目录用 `--duckdb-memory`、`--duckdb-temp` |
| 行级差异计数 | multiset 输出"仅金标 N 行 / 仅候选 M 行"；key 模式同时给出缺失/多出主键与逐列值差异 | 报告/JSON 的 `rows_only_golden/rows_only_candidate` |
| 进度输出 | CLI 每秒输出已处理文件数（stderr），不污染报告 | `--no-progress` 关闭 |
| 金标只读 | 所有模式都不会写金标目录 | - |

**数据集模式的限制**：两侧 schema 必须严格一致（先报 schema 差异）；key 模式要求主键非空且唯一；不支持浮点容差；嵌套类型（list/struct/map）请用 position 模式或 `--ignore-columns` 排除。

## 作为库使用

```python
from parquet_compare import CompareOptions, compare_paths

report = compare_paths(
    "golden_dir",
    "candidate_dir",
    CompareOptions(batch_size=131_072, float_tol=0.0, max_samples=50),
)
# 大数据：CompareOptions(align="multiset") 或 CompareOptions(align="key", key_columns=("id",))
print(report.consistent, report.total_value_diffs, report.total_null_diffs)
for d in report.diffs[:10]:
    print(d.file, d.row, d.column, d.key, d.golden, "->", d.candidate)
```

报告字段见 `compare.py` 的 `Report.to_dict()`：`consistent`、`summary`、`columns`（列级差异聚合）、`files`、`diffs`、`missing_files`、`extra_files`。

## 工作流（金标怎么用）

1. **冻结金标**：用原始代码 + 固定输入跑一次，产物目录只读保存；同时记录代码版本、pandas/pyarrow 版本、输入清单。
2. **跑候选**：修改后代码用**同一份输入**、输出到**全新目录**（pkl2parquet 的 `--force`/`--clean` 必须确认，否则旧的 `_manifest.json` 会让脚本跳过文件，候选里混入金标旧产物）。
3. **对比**：先比文件集合与行数（秒级），再全量值比较。
4. **差异定性**：区分“预期差异”（如修了 bug、明确改了 stringify 规则）与“非预期差异”。预期差异要写进变更说明，并在需要时重新生成金标（金标更新必须评审）。
5. **门禁**：CI 里以退出码 + JSON 报告为准；对比耗时远小于重跑两条流水线。

## 目录

```
parquet_compare/
├── __init__.py
├── compare.py      # 核心：文件发现、schema 对比、流式逐批值比较、快速路径、并行、报告
├── dataset.py      # 数据集级对齐：DuckDB 主键对齐（key）/ 行多重集（multiset）
├── cli.py          # 命令行、中文报告渲染、退出码、进度
├── __main__.py
└── tests/
    └── run_tests.py  # 31 个自测：类型/null/NaN/容差/行数/列序/多文件/批次对齐/嵌套/快速路径/并行/数据集对齐
```

运行自测：`python parquet_compare/tests/run_tests.py`

## 已知限制

- position 模式按位置对齐（第 N 行对第 N 行）；行顺序/文件切分变化时用 `--align multiset` 或 `--align key`。
- 数据集模式要求两侧 schema 严格一致、不支持浮点容差；嵌套类型请用 position 模式。
- key 模式要求主键非空且唯一；不满足会明确报错（提示改用 multiset 或先清洗数据）。
- 目前只比 parquet；pkl/csv 需先转成 parquet。
- 嵌套类型（list/struct）在 position 模式下走逐行兜底，速度较慢，但只在 Arrow 无向量化比较核时触发。
