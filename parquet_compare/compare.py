"""Parquet 双份数据一致性对比核心。

两种对比粒度：
  1. **position**（默认）：按文件对、按位置逐行逐列比较。适合输出顺序稳定的流水线。
  2. **key / multiset**：数据集级对比（DuckDB）。适合大数据场景下
     "行顺序变化 / 分片重排 / 文件切分变化" 的产物，按主键对齐或按行多重集比较。

设计原则:
  - 流式：按 batch 读取，内存只与 batch_size 有关（key/multiset 模式由 DuckDB 负责内存控制与落盘）；
  - 向量化：值比较走 pyarrow.compute，避免逐行 Python 循环；
  - 金标只读：金标目录不做任何写入；
  - schema 先比：列名、列顺序、Arrow 类型、可空性不一致单独报出，
    类型不一致的列不再做值比较；
  - 快速路径：字节完全相同的文件直接跳过解码（只做哈希）；
  - 并行：文件对之间可并行（线程池，pyarrow 计算会释放 GIL）。
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterator, Sequence

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

__all__ = [
    "CompareOptions",
    "Diff",
    "FileResult",
    "Report",
    "compare_paths",
    "discover_parquet",
    "report_json",
]


# --------------------------------------------------------------------------- #
# 数据结构
# --------------------------------------------------------------------------- #
@dataclass
class CompareOptions:
    batch_size: int = 131_072
    """一次读入的行数；只影响内存与速度，不影响结果。"""

    float_tol: float = 0.0
    """浮点容差（绝对）；0 表示要求完全相等。"""

    nan_equal: bool = True
    """两侧都是 NaN 时是否视为相等。"""

    max_samples: int = 20
    """最多保留多少条具体差异样本（差异计数始终是精确值）。"""

    ignore_columns: Sequence[str] = field(default_factory=tuple)
    """不参与比较的列（例如含随机 id / 写入时间戳的列）。"""

    ignore_column_order: bool = False
    """列顺序不一致是否忽略。"""

    ignore_nullability: bool = False
    """可空性（nullable）不一致是否忽略。"""

    type_mode: str = "exact"
    """exact: Arrow 类型必须完全一致；lossless: string/large_string 等等价族视为一致。"""

    # ---- 大数据场景 ----
    align: str = "position"
    """position: 按文件/位置比较；key: 按主键对齐比较；multiset: 按行多重集比较（后两者用 DuckDB）。"""

    key_columns: Sequence[str] = field(default_factory=tuple)
    """align='key' 时的主键列；要求两侧非空且唯一。"""

    workers: int = 0
    """position 模式下文件对并行数；0 = 自动（min(CPU, 文件数, 8)）。"""

    fast_path: bool = True
    """字节完全相同的文件跳过解码（多读一遍文件做哈希，但省掉解压+比较 CPU）。"""

    duckdb_memory: str | None = None
    """key/multiset 模式 DuckDB 内存上限，如 '4GB'；None 用 DuckDB 默认。"""

    duckdb_temp: str | None = None
    """key/multiset 模式 DuckDB 溢出临时目录；大表 join/去重需要可写目录。"""

    progress_cb: Callable[[int, int, int, int], None] | None = None
    """进度回调 (已处理文件数, 总文件数, 金标行数, 候选行数)；仅 position 模式。"""

    def __post_init__(self) -> None:
        if self.batch_size <= 0:
            raise ValueError("batch_size 必须为正整数")
        if self.float_tol < 0:
            raise ValueError("float_tol 不能为负")
        if self.max_samples < 0:
            raise ValueError("max_samples 不能为负")
        if self.type_mode not in ("exact", "lossless"):
            raise ValueError("type_mode 只能是 exact 或 lossless")
        if self.align not in ("position", "key", "multiset"):
            raise ValueError("align 只能是 position / key / multiset")
        if self.align == "key" and not self.key_columns:
            raise ValueError("align='key' 必须提供 key_columns")
        if self.align != "key" and self.key_columns:
            raise ValueError("key_columns 只在 align='key' 时有效")
        if self.workers < 0:
            raise ValueError("workers 不能为负")


@dataclass
class Diff:
    file: str
    kind: str  # schema / row_count / cell / row / file_missing / file_extra
    detail: str
    column: str | None = None
    row: int | None = None
    key: str | None = None
    golden: str | None = None
    candidate: str | None = None


@dataclass
class FileResult:
    file: str
    rows_golden: int = 0
    rows_candidate: int = 0
    columns: int = 0
    schema_ok: bool = True
    identical: bool = False
    status: str = "ok"  # ok / inconsistent / missing / extra / error
    error: str | None = None
    value_diffs: int = 0
    null_diffs: int = 0
    diffs: list[Diff] = field(default_factory=list)


@dataclass
class Report:
    golden: str
    candidate: str
    options: CompareOptions
    mode: str = "position"
    files: list[FileResult] = field(default_factory=list)
    column_stats: dict[str, dict[str, int]] = field(default_factory=dict)
    diffs: list[Diff] = field(default_factory=list)  # 具体差异样本（受 max_samples 限制）
    file_missing: list[str] = field(default_factory=list)
    file_extra: list[str] = field(default_factory=list)
    schema_mismatch_files: int = 0
    row_count_mismatch_files: int = 0
    cell_diff_files: int = 0
    error_files: int = 0
    identical_files: int = 0
    total_value_diffs: int = 0
    total_null_diffs: int = 0
    rows_only_golden: int = 0
    rows_only_candidate: int = 0
    dataset_file_count_golden: int = 0
    dataset_file_count_candidate: int = 0
    rows_golden: int = 0
    rows_candidate: int = 0
    error: str | None = None

    @property
    def consistent(self) -> bool:
        positional = self.mode == "position"
        files_ok = (
            not self.file_missing and not self.file_extra and self.error_files == 0
            if positional
            else self.error_files == 0
        )
        return (
            self.error is None
            and files_ok
            and self.schema_mismatch_files == 0
            and self.row_count_mismatch_files == 0
            and self.rows_only_golden == 0
            and self.rows_only_candidate == 0
            and self.total_value_diffs == 0
            and self.total_null_diffs == 0
        )

    @property
    def files_compared(self) -> int:
        return len([f for f in self.files if f.status in ("ok", "inconsistent")])

    def to_dict(self) -> dict[str, Any]:
        return {
            "golden": self.golden,
            "candidate": self.candidate,
            "mode": self.mode,
            "options": {
                "batch_size": self.options.batch_size,
                "float_tol": self.options.float_tol,
                "nan_equal": self.options.nan_equal,
                "max_samples": self.options.max_samples,
                "ignore_columns": list(self.options.ignore_columns),
                "ignore_column_order": self.options.ignore_column_order,
                "ignore_nullability": self.options.ignore_nullability,
                "type_mode": self.options.type_mode,
                "align": self.options.align,
                "key_columns": list(self.options.key_columns),
                "workers": self.options.workers,
                "fast_path": self.options.fast_path,
                "duckdb_memory": self.options.duckdb_memory,
            },
            "consistent": self.consistent,
            "error": self.error,
            "summary": {
                "mode": self.mode,
                "files_compared": self.files_compared,
                "files_missing": len(self.file_missing),
                "files_extra": len(self.file_extra),
                "files_error": self.error_files,
                "schema_mismatch_files": self.schema_mismatch_files,
                "row_count_mismatch_files": self.row_count_mismatch_files,
                "cell_diff_files": self.cell_diff_files,
                "identical_files": self.identical_files,
                "value_diffs": self.total_value_diffs,
                "null_diffs": self.total_null_diffs,
                "rows_only_golden": self.rows_only_golden,
                "rows_only_candidate": self.rows_only_candidate,
                "dataset_files_golden": self.dataset_file_count_golden,
                "dataset_files_candidate": self.dataset_file_count_candidate,
                "rows_golden": self.rows_golden,
                "rows_candidate": self.rows_candidate,
            },
            "columns": self.column_stats,
            "files": [
                {
                    "file": f.file,
                    "status": f.status,
                    "rows_golden": f.rows_golden,
                    "rows_candidate": f.rows_candidate,
                    "columns": f.columns,
                    "schema_ok": f.schema_ok,
                    "identical": f.identical,
                    "value_diffs": f.value_diffs,
                    "null_diffs": f.null_diffs,
                    "error": f.error,
                    "diffs": [d.__dict__ for d in f.diffs],
                }
                for f in self.files
            ],
            "diffs": [d.__dict__ for d in self.diffs],
            "missing_files": self.file_missing,
            "extra_files": self.file_extra,
        }


# --------------------------------------------------------------------------- #
# 文件发现 / 快速路径
# --------------------------------------------------------------------------- #
def discover_parquet(root: Path) -> dict[str, Path]:
    """返回 {相对路径: 绝对路径}，相对路径统一用 / 分隔。"""
    if root.is_file():
        return {root.name: root}
    found: dict[str, Path] = {}
    for path in sorted(root.rglob("*.parquet")):
        if path.is_file():
            found[path.relative_to(root).as_posix()] = path
    return found


def _file_digest(path: Path, chunk: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            block = handle.read(chunk)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


def _byte_identical(golden: Path, candidate: Path) -> bool:
    """字节级相同（文件大小不同直接判否，避免无谓哈希）。"""
    try:
        if golden.stat().st_size != candidate.stat().st_size:
            return False
        return _file_digest(golden) == _file_digest(candidate)
    except OSError:
        return False


# --------------------------------------------------------------------------- #
# 类型与标量
# --------------------------------------------------------------------------- #
def _is_string_like(dtype: pa.DataType) -> bool:
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return True
    checker = getattr(pa.types, "is_string_view", None)
    return bool(checker and checker(dtype))


def _is_binary_like(dtype: pa.DataType) -> bool:
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return True
    checker = getattr(pa.types, "is_binary_view", None)
    return bool(checker and checker(dtype))


def type_signature(dtype: pa.DataType, mode: str = "exact") -> str:
    """把 Arrow 类型映射成可比较的签名。"""
    if mode == "lossless":
        if _is_string_like(dtype):
            return "string*"
        if _is_binary_like(dtype):
            return "binary*"
    return str(dtype)


def _render(value: Any, limit: int = 120) -> str:
    """把单元格值渲染成短字符串，用于报告。"""
    if value is None:
        return "null"
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        return repr(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        text = f"0x{bytes(value).hex()}"
        return text if len(text) <= limit else f"{text[:limit]}..."
    if isinstance(value, (list, dict, tuple)):
        text = repr(value)
    else:
        text = str(value)
    return text if len(text) <= limit else f"{text[:limit]}..."


def _scalar_equal(a: Any, b: Any, nan_equal: bool, tol: float, depth: int = 0) -> bool:
    """嵌套类型的逐行兜底比较。"""
    if depth > 32:  # pragma: no cover - 防御性
        return a == b
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, float) and isinstance(b, float):
        if math.isnan(a) or math.isnan(b):
            return nan_equal and math.isnan(a) and math.isnan(b)
        if tol > 0:
            return a == b or abs(a - b) <= tol
        return a == b
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(
            _scalar_equal(x, y, nan_equal, tol, depth + 1) for x, y in zip(a, b)
        )
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(
            _scalar_equal(a[k], b[k], nan_equal, tol, depth + 1) for k in a
        )
    try:
        return a == b
    except Exception:  # pragma: no cover
        return False


# --------------------------------------------------------------------------- #
# schema 对比
# --------------------------------------------------------------------------- #
def _compare_schemas(
    rel: str,
    golden: pa.Schema,
    candidate: pa.Schema,
    opts: CompareOptions,
) -> tuple[list[tuple[str, str]], bool, list[Diff]]:
    """比较 schema，返回 (可做值比较的列对, schema 是否一致, 差异列表)。"""
    g_names = list(golden.names)
    c_names = list(candidate.names)
    ignore = set(opts.ignore_columns)
    diffs: list[Diff] = []
    schema_ok = True

    for name in [n for n in g_names if n not in c_names and n not in ignore]:
        schema_ok = False
        diffs.append(Diff(rel, "schema", f"候选缺少列 {name!r}"))
    for name in [n for n in c_names if n not in g_names and n not in ignore]:
        schema_ok = False
        diffs.append(Diff(rel, "schema", f"候选多出列 {name!r}"))

    common_in_g = [n for n in g_names if n in c_names and n not in ignore]
    common_in_c = [n for n in c_names if n in g_names and n not in ignore]
    if common_in_g != common_in_c and not opts.ignore_column_order:
        schema_ok = False
        if set(common_in_g) == set(common_in_c):
            first = next(
                (i for i, (x, y) in enumerate(zip(common_in_g, common_in_c)) if x != y),
                0,
            )
            detail = (
                "列顺序不一致"
                f"（首个不同位置 index={first}: {common_in_g[first]} vs {common_in_c[first]}）"
            )
        else:
            detail = "列顺序/列集合不一致"
        diffs.append(Diff(rel, "schema", detail))

    g_fields = {f.name: f for f in golden}
    c_fields = {f.name: f for f in candidate}
    pairs: list[tuple[str, str]] = []
    for name in common_in_g:
        gf, cf = g_fields[name], c_fields[name]
        if gf.type != cf.type and (
            opts.type_mode == "exact"
            or type_signature(gf.type, "lossless") != type_signature(cf.type, "lossless")
        ):
            schema_ok = False
            diffs.append(
                Diff(rel, "schema", f"列类型不一致: 金标={gf.type} 候选={cf.type}", column=name)
            )
            continue
        if not opts.ignore_nullability and gf.nullable != cf.nullable:
            schema_ok = False
            diffs.append(
                Diff(
                    rel,
                    "schema",
                    f"可空性不一致: 金标 nullable={gf.nullable} 候选 nullable={cf.nullable}",
                    column=name,
                )
            )
        pairs.append((name, name))
    return pairs, schema_ok, diffs


# --------------------------------------------------------------------------- #
# 值对比
# --------------------------------------------------------------------------- #
def _bad_mask(a: pa.Array, b: pa.Array, opts: CompareOptions) -> tuple[pa.Array, pa.Array]:
    """返回 (不一致掩码, 一空一非空掩码)。两个掩码均为无 null 的布尔数组。"""
    a_null = a.is_null()
    b_null = b.is_null()
    both_null = pc.and_(a_null, b_null)
    one_null = pc.xor(a_null, b_null)

    dtype = a.type
    try:
        raw_ok = pc.equal(a, b)
    except (pa.ArrowNotImplementedError, pa.ArrowInvalid, pa.ArrowTypeError):
        raw_ok = _rowwise_ok(a, b, opts)

    if opts.float_tol > 0 and pa.types.is_floating(dtype):
        try:
            diff = pc.abs(pc.subtract(a, b))
            raw_ok = pc.or_(raw_ok, pc.less_equal(diff, opts.float_tol))
        except (pa.ArrowNotImplementedError, pa.ArrowInvalid):
            pass

    if opts.nan_equal and pa.types.is_floating(dtype):
        try:
            nan = pc.and_(pc.is_nan(a), pc.is_nan(b))
            raw_ok = pc.if_else(nan, pa.scalar(True), raw_ok)
        except pa.ArrowNotImplementedError:  # pragma: no cover
            pass

    ok = pc.if_else(both_null, pa.scalar(True), raw_ok)
    ok = pc.if_else(one_null, pa.scalar(False), ok)
    ok = pc.fill_null(ok, False)
    return pc.invert(ok), one_null


def _rowwise_ok(a: pa.Array, b: pa.Array, opts: CompareOptions) -> pa.Array:
    """Arrow 不支持的类型的逐行兜底（慢，只在嵌套/字典列上触发）。"""
    values = [
        _scalar_equal(x, y, opts.nan_equal, opts.float_tol)
        for x, y in zip(a.to_pylist(), b.to_pylist())
    ]
    return pa.array(values, type=pa.bool_())


def _iter_segments(
    golden: pq.ParquetFile,
    candidate: pq.ParquetFile,
    g_cols: Sequence[str],
    c_cols: Sequence[str],
    batch_size: int,
) -> Iterator[tuple[int, pa.RecordBatch, int, pa.RecordBatch, int, int]]:
    """按全局行号对齐两个文件，逐段产出 (起始行号, A批次, A偏移, B批次, B偏移, 长度)。"""
    a_iter = golden.iter_batches(batch_size=batch_size, columns=list(g_cols))
    b_iter = candidate.iter_batches(batch_size=batch_size, columns=list(c_cols))
    a = next(a_iter, None)
    b = next(b_iter, None)
    a_off = b_off = 0
    pos = 0
    while a is not None and b is not None:
        length = min(a.num_rows - a_off, b.num_rows - b_off)
        if length > 0:
            yield pos, a, a_off, b, b_off, length
            pos += length
            a_off += length
            b_off += length
        if a_off >= a.num_rows:
            a = next(a_iter, None)
            a_off = 0
        if b_off >= b.num_rows:
            b = next(b_iter, None)
            b_off = 0


def _batch_column(batch: pa.RecordBatch, name: str) -> pa.Array:
    return batch.column(batch.schema.get_field_index(name))


def _compare_file(
    rel: str,
    golden_path: Path,
    candidate_path: Path,
    opts: CompareOptions,
    report: Report,
) -> FileResult:
    result = FileResult(file=rel)

    # 快速路径：字节级相同 → 无需解码
    if opts.fast_path and _byte_identical(golden_path, candidate_path):
        pf = pq.ParquetFile(golden_path)
        result.rows_golden = result.rows_candidate = pf.metadata.num_rows
        result.columns = len(pf.schema_arrow)
        result.identical = True
        result.status = "ok"
        report.identical_files += 1
        report.files.append(result)
        return result

    golden_pf = pq.ParquetFile(golden_path)
    candidate_pf = pq.ParquetFile(candidate_path)

    g_schema = golden_pf.schema_arrow.remove_metadata()
    c_schema = candidate_pf.schema_arrow.remove_metadata()
    result.columns = len(g_schema)
    result.rows_golden = golden_pf.metadata.num_rows
    result.rows_candidate = candidate_pf.metadata.num_rows

    pairs, schema_ok, schema_diffs = _compare_schemas(rel, g_schema, c_schema, opts)
    result.schema_ok = schema_ok
    result.diffs.extend(schema_diffs)
    if not schema_ok:
        report.schema_mismatch_files += 1

    if result.rows_golden != result.rows_candidate:
        report.row_count_mismatch_files += 1
        result.diffs.append(
            Diff(
                rel,
                "row_count",
                f"行数不一致: 金标={result.rows_golden:,} 候选={result.rows_candidate:,}",
            )
        )

    if not pairs:
        result.status = "inconsistent" if result.diffs else "ok"
        report.files.append(result)
        return result

    g_cols = [g for g, _ in pairs]
    c_cols = [c for _, c in pairs]
    per_col_value = {g: 0 for g, _ in pairs}
    per_col_null = {g: 0 for g, _ in pairs}
    sample_budget = opts.max_samples

    try:
        for pos, a_batch, a_off, b_batch, b_off, length in _iter_segments(
            golden_pf, candidate_pf, g_cols, c_cols, opts.batch_size
        ):
            for g_name, c_name in pairs:
                a = _batch_column(a_batch, g_name).slice(a_off, length)
                b = _batch_column(b_batch, c_name).slice(b_off, length)
                bad, one_null = _bad_mask(a, b, opts)
                n_bad = int(pc.sum(pc.cast(bad, pa.int64())).as_py() or 0)
                if n_bad == 0:
                    continue
                n_null = int(pc.sum(pc.cast(one_null, pa.int64())).as_py() or 0)
                per_col_value[g_name] += n_bad - n_null
                per_col_null[g_name] += n_null

                if sample_budget > 0:
                    for local in pc.indices_nonzero(bad).to_pylist()[:sample_budget]:
                        sample_budget -= 1
                        av = a[local].as_py()
                        bv = b[local].as_py()
                        d = Diff(
                            rel,
                            "cell",
                            "null 与值不一致" if (av is None) != (bv is None) else "值不一致",
                            column=g_name,
                            row=pos + int(local),
                            golden=_render(av),
                            candidate=_render(bv),
                        )
                        result.diffs.append(d)
                        report.diffs.append(d)
                        if sample_budget <= 0:
                            break
    except Exception as exc:  # 读取/比较异常单独记录，不中断整个任务
        result.error = f"{type(exc).__name__}: {exc}"
        result.status = "error"
        report.error_files += 1
        report.files.append(result)
        return result

    result.value_diffs = sum(per_col_value.values())
    result.null_diffs = sum(per_col_null.values())
    report.total_value_diffs += result.value_diffs
    report.total_null_diffs += result.null_diffs
    for name in per_col_value:
        if per_col_value[name] or per_col_null[name]:
            stats = report.column_stats.setdefault(
                name, {"value_diffs": 0, "null_diffs": 0, "files": 0}
            )
            stats["value_diffs"] += per_col_value[name]
            stats["null_diffs"] += per_col_null[name]
            stats["files"] += 1

    if result.value_diffs or result.null_diffs:
        report.cell_diff_files += 1
        result.diffs.append(
            Diff(
                rel,
                "cell",
                f"该文件共 {result.value_diffs + result.null_diffs:,} 处单元格不一致"
                f"（值 {result.value_diffs:,} / null {result.null_diffs:,}）",
            )
        )
    result.status = "inconsistent" if result.diffs else "ok"
    report.files.append(result)
    return result


# --------------------------------------------------------------------------- #
# 并行合并
# --------------------------------------------------------------------------- #
def _new_local(opts: CompareOptions) -> Report:
    return Report(golden="", candidate="", options=opts, mode=opts.align)


def _position_task(rel: str, golden: Path, candidate: Path, opts: CompareOptions) -> Report:
    local = _new_local(opts)
    _compare_file(rel, golden, candidate, opts, local)
    return local


def _merge_reports(target: Report, local: Report) -> None:
    target.files.extend(local.files)
    target.diffs.extend(local.diffs)
    target.schema_mismatch_files += local.schema_mismatch_files
    target.row_count_mismatch_files += local.row_count_mismatch_files
    target.cell_diff_files += local.cell_diff_files
    target.error_files += local.error_files
    target.identical_files += local.identical_files
    target.total_value_diffs += local.total_value_diffs
    target.total_null_diffs += local.total_null_diffs
    for name, stats in local.column_stats.items():
        mine = target.column_stats.setdefault(
            name, {"value_diffs": 0, "null_diffs": 0, "files": 0}
        )
        for key, value in stats.items():
            mine[key] = mine.get(key, 0) + value


def _resolve_workers(opts: CompareOptions, total: int) -> int:
    if opts.workers > 0:
        return max(1, min(opts.workers, total))
    cpu = os.cpu_count() or 4
    return max(1, min(total, cpu, 8))


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def compare_paths(
    golden: str | Path,
    candidate: str | Path,
    options: CompareOptions | None = None,
) -> Report:
    """对比两份 parquet 数据（单文件或目录树），金标只读。"""
    opts = options or CompareOptions()
    golden_path = Path(golden)
    candidate_path = Path(candidate)
    report = Report(
        golden=str(golden_path), candidate=str(candidate_path), options=opts, mode=opts.align
    )

    if not golden_path.exists():
        report.error = f"金标路径不存在: {golden_path}"
        return report
    if not candidate_path.exists():
        report.error = f"候选路径不存在: {candidate_path}"
        return report

    g_files = discover_parquet(golden_path)
    c_files = discover_parquet(candidate_path)
    if not g_files:
        report.error = f"金标路径下没有 parquet 文件: {golden_path}"
        return report

    if opts.align in ("key", "multiset"):
        from .dataset import compare_dataset

        return compare_dataset(report, g_files, c_files, opts)

    report.file_missing = sorted(set(g_files) - set(c_files))
    report.file_extra = sorted(set(c_files) - set(g_files))

    pairs = [(rel, g_files[rel], c_files[rel]) for rel in sorted(set(g_files) & set(c_files))]
    total = len(pairs)
    workers = _resolve_workers(opts, total)
    processed = 0
    last_notify = time.monotonic()

    def _notify() -> None:
        nonlocal processed, last_notify
        processed += 1
        if opts.progress_cb is None:
            return
        now = time.monotonic()
        if processed == total or now - last_notify >= 1.0:
            opts.progress_cb(processed, total, 0, 0)
            last_notify = now

    if workers <= 1 or total <= 1:
        for rel, gp, cp in pairs:
            _compare_file(rel, gp, cp, opts, report)
            _notify()
    else:
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="pqcmp") as pool:
            futures = [
                pool.submit(_position_task, rel, gp, cp, opts)
                for rel, gp, cp in pairs
            ]
            for future in as_completed(futures):
                try:
                    local = future.result()
                except Exception as exc:  # pragma: no cover - 防御性
                    report.error_files += 1
                    report.files.append(
                        FileResult(file="<unknown>", status="error", error=str(exc))
                    )
                    continue
                _merge_reports(report, local)
                _notify()

    report.diffs = report.diffs[: opts.max_samples]
    report.rows_golden = sum(f.rows_golden for f in report.files)
    report.rows_candidate = sum(f.rows_candidate for f in report.files)
    for rel in report.file_missing:
        report.files.append(FileResult(file=rel, status="missing"))
    for rel in report.file_extra:
        report.files.append(FileResult(file=rel, status="extra"))
    return report


def report_json(report: Report, indent: int = 2) -> str:
    return json.dumps(report.to_dict(), ensure_ascii=False, indent=indent)
