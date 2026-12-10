# parquet-compare（DSH 数据对比插件）

对比两份 parquet 数据是否一致：**原始代码产出的数据作为金标（golden），修改后代码产出的数据作为候选（candidate）**，逐文件、逐列、逐行、逐单元格校验，定位到"哪个文件、哪一列、第几行、金标值 vs 候选值"。

面向场景：改造 `pkl → parquet` 这类数据流水线时，先用原始代码跑一份金标产物，改完代码再跑一份候选产物，自动判定两者一致。

## 组成

| 目录 | 说明 |
|---|---|
| [`parquet_compare/`](parquet_compare/README.md) | Python 对比核心 + CLI（默认只依赖 pyarrow；大数据对齐模式可选依赖 duckdb） |
| [`dsh-plugins/parquet-compare/`](dsh-plugins/parquet-compare/index.js) | DSH **Agent 工具**插件：会话里调用 `parquet_compare` 工具 |
| [`dsh-plugins/parquet-compare-ui/`](dsh-plugins/parquet-compare-ui/client.js) | DSH **桌面面板**插件：左侧栏“数据对比”图标 + 主面板（输入路径、看差异、下载 JSON 报告） |
| [`demo-parquet/`](demo-parquet) | 演示数据（含 1 处值差异 + 1 处 int32/int64 类型差异） |
| [`数据对比插件设计与使用说明.md`](数据对比插件设计与使用说明.md) | 设计说明：对比需要考量的全部维度（对齐、schema/类型、值语义、金标治理、性能、pkl2parquet 特定坑） |

## 校验内容

- **文件集合**：两边相对路径一一对应，缺失/多余都报（position 模式）；
- **schema**：列名、列顺序、Arrow 字段类型（int32≠int64、timestamp 时区/单位、decimal 精度、string/large_string…）、可空性 nullable；
- **行数**；
- **单元格值**：逐行逐列；null 与 null 相等、一边 null 一边有值单独计 `null_diffs`；NaN 默认视为相等；浮点默认精确、可选绝对容差；
- **数据集级对齐（大数据）**：`--align multiset` 按行多重集、`--align key --key-cols ...` 按主键对齐，忽略文件切分与行顺序，定位到主键/列/值。

类型不一致的列只报 schema 差异、不做值比较，避免类型问题被大量值差异淹没。

## 大数据场景

| 能力 | 用法 |
|---|---|
| 行多重集比较（忽略行序/文件切分） | `--align multiset`（需 `pip install duckdb`） |
| 主键对齐（定位到主键） | `--align key --key-cols id,dt`（需 duckdb；主键要求非空唯一） |
| 字节相同文件快速跳过 | 默认开启；`--no-fast-path` 关闭 |
| 文件对并行 | `--workers 8` |
| DuckDB 内存/溢写控制 | `--duckdb-memory 4GB --duckdb-temp <快盘>` |
| 进度 | 默认 stderr 每秒输出，`--no-progress` 关闭 |

## 命令行用法

```bash
pip install pyarrow          # 大数据对齐模式再加 pip install duckdb

# 对比两个目录（递归匹配 *.parquet，按相对路径一一对应）
python -m parquet_compare D:/data/stage_golden D:/data/stage_new --json reports/diff.json

# 常见选项
python -m parquet_compare old new --ignore-columns row_id,ingest_ts   # 忽略易变列
python -m parquet_compare old new --float-tol 1e-9                    # 浮点容差
python -m parquet_compare old new --ignore-column-order               # 列顺序不同但值一致
python -m parquet_compare old new --type-mode lossless                # string 族视为等价

# 大数据：行顺序/文件切分可能变化
python -m parquet_compare old new --align multiset
python -m parquet_compare old new --align key --key-cols id,dt --workers 8
```

退出码：`0` 完全一致 / `1` 存在差异 / `2` 参数或 IO 错误，可直接做 CI 门禁。

## DSH 插件安装

插件用 `plugin_manager` 的 `install_bundle` 安装本地目录即可（DSH 会写入 profile 并热加载）：

```
plugin_manager(action="install_bundle", target="<绝对路径>/dsh-plugins/parquet-compare-ui")
plugin_manager(action="install_bundle", target="<绝对路径>/dsh-plugins/parquet-compare")
```

面板插件安装后，左侧栏全局面板图标区（与“插件”“自动化任务”同一排）会出现 **“数据对比”** 图标；若未出现刷新页面一次。

插件运行需要带 `pyarrow` 的 Python；解释器探测顺序：插件 `config.python` → 环境变量 `DSH_PARQUET_COMPARE_PYTHON` → 工作区 `.venv-parquet-compare` → `PATH` 中的 `python`/`py`/`python3`。

## 自测

```bash
python parquet_compare/tests/run_tests.py   # 31 项：类型/null/NaN/容差/行数/列序/多文件/批次对齐/嵌套/时区/可空性/快速路径/并行/数据集对齐
```

## License

MIT
