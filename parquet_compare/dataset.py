"""数据集级对比（大数据场景）：主键对齐 / 行多重集比较，基于 DuckDB。

适用：产物行顺序变化（并行落盘、分组、排序）、文件切分方式变化时，
position 模式会产生大量假差异；此时用 key 或 multiset 模式按"逻辑数据"比较。

限制：
  - 需要安装 duckdb（可选依赖）：pip install duckdb
  - 两侧 schema 必须严格一致（先做 schema 校验，再比数据）
  - 不支持浮点容差（SQL 精确比较）；需要容差时请用 position 模式
  - 嵌套类型（list/struct/map）不支持，请用 position 模式或 ignore_columns 排除
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from .compare import (
    CompareOptions,
    Diff,
    FileResult,
    Report,
    _compare_schemas,
    _render,
)

__all__ = ["compare_dataset"]


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #
def _q(name: str) -> str:
    """SQL 标识符引用。"""
    return '"' + str(name).replace('"', '""') + '"'


def _escape_sql_string(value: str) -> str:
    return str(value).replace("'", "''")


def _sql_list(paths: Sequence[Path]) -> str:
    items = ", ".join(f"'{_escape_sql_string(p.as_posix())}'" for p in paths)
    return f"[{items}]"


def _select_expr(paths: Sequence[Path], columns: Sequence[str]) -> str:
    projection = ", ".join(_q(c) for c in columns) if columns else "*"
    return f"(SELECT {projection} FROM read_parquet({_sql_list(paths)}))"


def _read_schema(path: Path) -> pa.Schema:
    return pq.ParquetFile(path).schema_arrow.remove_metadata()


def _dataset_type_supported(dtype: pa.DataType) -> bool:
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype):
        return False
    if pa.types.is_struct(dtype) or pa.types.is_map(dtype):
        return False
    if hasattr(pa.types, "is_list_view") and pa.types.is_list_view(dtype):
        return False
    return True


# --------------------------------------------------------------------------- #
# 校验
# --------------------------------------------------------------------------- #
def _validate_side(
    report: Report,
    files: dict[str, Path],
    opts: CompareOptions,
    label: str,
) -> pa.Schema | None:
    """校验同一侧所有文件的 schema 一致；返回期望 schema（失败返回 None）。"""
    items = sorted(files.items())
    expected = _read_schema(items[0][1])
    for rel, path in items[1:]:
        schema = _read_schema(path)
        _, ok, diffs = _compare_schemas(rel, expected, schema, opts)
        if not ok:
            report.schema_mismatch_files += 1
            report.files.append(
                FileResult(file=rel, schema_ok=False, status="inconsistent", diffs=diffs)
            )
            report.error = (
                f"{label}侧文件 schema 不一致（{rel} 与 {items[0][0]}）："
                "数据集级对比要求同侧 schema 一致；请先修复，或改用 --align position"
            )
            return None
    return expected


def _sum_rows(files: dict[str, Path]) -> int:
    total = 0
    for path in files.values():
        total += pq.ParquetFile(path).metadata.num_rows
    return total


def _check_dataset_types(report: Report, schema: pa.Schema, opts: CompareOptions) -> bool:
    ignore = set(opts.ignore_columns)
    for field in schema:
        if field.name in ignore:
            continue
        if not _dataset_type_supported(field.type):
            report.error = (
                f"dataset 模式不支持嵌套类型列 {field.name!r}（{field.type}）；"
                "请用 --align position，或用 --ignore-columns 排除该列"
            )
            return False
    return True


# --------------------------------------------------------------------------- #
# DuckDB 连接
# --------------------------------------------------------------------------- #
def _connect(opts: CompareOptions):
    try:
        import duckdb
    except ImportError as exc:  # pragma: no cover - 环境相关
        raise RuntimeError(
            "key/multiset 模式需要 duckdb：pip install duckdb（或改用 --align position）"
        ) from exc

    con = duckdb.connect()
    threads = opts.workers if opts.workers > 0 else (os.cpu_count() or 4)
    con.execute(f"SET threads={int(threads)}")
    con.execute("SET preserve_insertion_order=false")
    if opts.duckdb_memory:
        con.execute(f"SET memory_limit='{_escape_sql_string(opts.duckdb_memory)}'")
    if opts.duckdb_temp:
        con.execute(f"SET temp_directory='{_escape_sql_string(opts.duckdb_temp)}'")
    return con


def _add_dataset_result(report: Report, schema: pa.Schema) -> None:
    status = "inconsistent" if (
        report.rows_only_golden
        or report.rows_only_candidate
        or report.total_value_diffs
        or report.total_null_diffs
    ) else "ok"
    result = FileResult(
        file="<dataset>",
        rows_golden=report.rows_golden,
        rows_candidate=report.rows_candidate,
        columns=len(schema),
        status=status,
    )
    result.value_diffs = report.total_value_diffs
    result.null_diffs = report.total_null_diffs
    if status == "inconsistent":
        result.diffs.append(
            Diff(
                "<dataset>",
                "row" if report.mode == "multiset" else "cell",
                f"数据集级差异：仅金标 {report.rows_only_golden:,} 行 / "
                f"仅候选 {report.rows_only_candidate:,} 行 / "
                f"值差异 {report.total_value_diffs:,} / null 差异 {report.total_null_diffs:,}",
            )
        )
    report.files.append(result)


def _record_columns(
    report: Report, per_col: dict[str, tuple[int, int]]
) -> None:
    for name, (value_diffs, null_diffs) in per_col.items():
        if value_diffs or null_diffs:
            stats = report.column_stats.setdefault(
                name, {"value_diffs": 0, "null_diffs": 0, "files": 0}
            )
            stats["value_diffs"] += value_diffs
            stats["null_diffs"] += null_diffs
            stats["files"] += 1


# --------------------------------------------------------------------------- #
# 主键对齐（key）
# --------------------------------------------------------------------------- #
def _compare_key(
    con,
    report: Report,
    g_paths: Sequence[Path],
    c_paths: Sequence[Path],
    schema: pa.Schema,
    pairs: list[tuple[str, str]],
    opts: CompareOptions,
) -> None:
    import duckdb

    keys = list(opts.key_columns)
    missing_keys = [k for k in keys if k not in schema.names]
    if missing_keys:
        report.error = f"主键列不存在: {', '.join(missing_keys)}"
        return

    required = list(dict.fromkeys([*keys, *[g for g, _ in pairs]]))
    g_expr = _select_expr(g_paths, required)
    c_expr = _select_expr(c_paths, required)

    # 主键非空 + 唯一
    for label, expr in (("金标", g_expr), ("候选", c_expr)):
        null_cond = " OR ".join(f"{_q(k)} IS NULL" for k in keys)
        nulls = con.execute(f"SELECT COUNT(*) FROM {expr} WHERE {null_cond}").fetchone()[0]
        if nulls:
            report.error = (
                f"{label}侧主键存在 NULL（{nulls:,} 行）：{', '.join(keys)}；"
                "主键对齐要求主键非空，请先处理数据或用 --align multiset"
            )
            return
        key_projection = ", ".join(_q(k) for k in keys)
        dups = con.execute(
            f"SELECT COUNT(*) FROM (SELECT {key_projection} FROM {expr} "
            "GROUP BY ALL HAVING COUNT(*) > 1)"
        ).fetchone()[0]
        if dups:
            report.error = (
                f"{label}侧主键不唯一（{dups:,} 个重复键组）：{', '.join(keys)}；"
                "主键对齐要求主键唯一，请先处理数据或用 --align multiset"
            )
            return

    value_cols = [g for g, _ in pairs if g not in keys]
    key_sel_g = ", ".join(f"g.{_q(k)} AS {_q('g_' + k)}" for k in keys)
    key_sel_c = ", ".join(f"c.{_q(k)} AS {_q('c_' + k)}" for k in keys)
    val_sel_g = ", ".join(f"g.{_q(n)} AS {_q('g_' + n)}" for n in value_cols)
    val_sel_c = ", ".join(f"c.{_q(n)} AS {_q('c_' + n)}" for n in value_cols)
    selects = [part for part in (key_sel_g, key_sel_c, val_sel_g, val_sel_c) if part]
    on_clause = " AND ".join(f"g.{_q(k)} = c.{_q(k)}" for k in keys)
    joined = (
        f"SELECT {', '.join(selects)} "
        f"FROM {g_expr} g FULL OUTER JOIN {c_expr} c ON {on_clause}"
    )

    counter_exprs = [
        f"COUNT(*) FILTER (WHERE {_q('g_' + keys[0])} IS NULL) AS cand_only",
        f"COUNT(*) FILTER (WHERE {_q('c_' + keys[0])} IS NULL) AS gold_only",
        f"COUNT(*) FILTER (WHERE {_q('g_' + keys[0])} IS NOT NULL AND {_q('c_' + keys[0])} IS NOT NULL) AS matched",
    ]
    for index, name in enumerate(value_cols):
        counter_exprs.append(
            f"COUNT(*) FILTER (WHERE {_q('g_' + keys[0])} IS NOT NULL AND {_q('c_' + keys[0])} IS NOT NULL "
            f"AND {_q('g_' + name)} IS DISTINCT FROM {_q('c_' + name)}) AS d{index}"
        )
        counter_exprs.append(
            f"COUNT(*) FILTER (WHERE {_q('g_' + keys[0])} IS NOT NULL AND {_q('c_' + keys[0])} IS NOT NULL "
            f"AND ({_q('g_' + name)} IS NULL) <> ({_q('c_' + name)} IS NULL)) AS n{index}"
        )

    sql = f"WITH j AS ({joined}) SELECT {', '.join(counter_exprs)} FROM j"
    row = con.execute(sql).fetchone()
    assert row is not None
    report.rows_only_candidate = int(row[0] or 0)
    report.rows_only_golden = int(row[1] or 0)
    per_col: dict[str, tuple[int, int]] = {}
    for index, name in enumerate(value_cols):
        distinct = int(row[3 + index * 2] or 0)
        null_pattern = int(row[4 + index * 2] or 0)
        per_col[name] = (distinct - null_pattern, null_pattern)
    report.total_value_diffs = sum(v for v, _ in per_col.values())
    report.total_null_diffs = sum(n for _, n in per_col.values())
    _record_columns(report, per_col)

    # 差异样本
    if opts.max_samples > 0:
        conditions = [f"{_q('g_' + keys[0])} IS NULL OR {_q('c_' + keys[0])} IS NULL"]
        conditions += [
            f"{_q('g_' + n)} IS DISTINCT FROM {_q('c_' + n)}" for n in value_cols
        ]
        sample_sql = (
            f"WITH j AS ({joined}) SELECT * FROM j WHERE {' OR '.join(conditions)} "
            f"LIMIT {int(opts.max_samples)}"
        )
        cursor = con.execute(sample_sql)
        columns = [desc[0] for desc in cursor.description]
        for raw_row in cursor.fetchall():
            record = dict(zip(columns, raw_row))
            key_text = _format_key(record, keys)
            if all(record.get(f"g_{k}") is None for k in keys):
                report.diffs.append(
                    Diff("<dataset>", "row", "仅候选有该主键", key=key_text,
                         candidate=key_text)
                )
                continue
            if all(record.get(f"c_{k}") is None for k in keys):
                report.diffs.append(
                    Diff("<dataset>", "row", "仅金标有该主键", key=key_text,
                         golden=key_text)
                )
                continue
            for name in value_cols:
                golden_value = record.get(f"g_{name}")
                candidate_value = record.get(f"c_{name}")
                if _value_equal(golden_value, candidate_value, opts):
                    continue
                detail = (
                    "null 与值不一致"
                    if (golden_value is None) != (candidate_value is None)
                    else "值不一致"
                )
                report.diffs.append(
                    Diff(
                        "<dataset>",
                        "cell",
                        detail,
                        column=name,
                        key=key_text,
                        golden=_render(golden_value),
                        candidate=_render(candidate_value),
                    )
                )
        report.diffs = report.diffs[: opts.max_samples]


def _format_key(record: dict[str, Any], keys: Sequence[str]) -> str:
    parts = []
    for key in keys:
        value = record.get(f"g_{key}")
        if value is None:
            value = record.get(f"c_{key}")
        parts.append(f"{key}={_render(value)}")
    return ", ".join(parts)


def _value_equal(a: Any, b: Any, opts: CompareOptions) -> bool:
    """SQL 侧出来的值再按 NaN/浮点语义判一次（SQL 与 Arrow 的 NaN 语义可能不同）。"""
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, float) and isinstance(b, float):
        import math

        if math.isnan(a) or math.isnan(b):
            return opts.nan_equal and math.isnan(a) and math.isnan(b)
        if opts.float_tol > 0:
            return a == b or abs(a - b) <= opts.float_tol
    return a == b


# --------------------------------------------------------------------------- #
# 行多重集（multiset）
# --------------------------------------------------------------------------- #
def _compare_multiset(
    con,
    report: Report,
    g_paths: Sequence[Path],
    c_paths: Sequence[Path],
    schema: pa.Schema,
    pairs: list[tuple[str, str]],
    opts: CompareOptions,
) -> None:
    columns = [g for g, _ in pairs]
    g_expr = _select_expr(g_paths, columns)
    c_expr = _select_expr(c_paths, columns)

    def only_count(left: str, right: str) -> int:
        return int(
            con.execute(
                f"SELECT COUNT(*) FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})"
            ).fetchone()[0]
        )

    report.rows_only_golden = only_count(g_expr, c_expr)
    report.rows_only_candidate = only_count(c_expr, g_expr)

    if opts.max_samples > 0:
        for label, left, right, is_golden in (
            ("金标多出该行", g_expr, c_expr, True),
            ("候选多出该行", c_expr, g_expr, False),
        ):
            if (report.rows_only_golden if is_golden else report.rows_only_candidate) == 0:
                continue
            cursor = con.execute(
                f"SELECT * FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right}) "
                f"LIMIT {int(opts.max_samples)}"
            )
            names = [desc[0] for desc in cursor.description]
            for raw_row in cursor.fetchall():
                record = dict(zip(names, raw_row))
                text = "; ".join(f"{name}={_render(value)}" for name, value in record.items())
                report.diffs.append(
                    Diff(
                        "<dataset>",
                        "row",
                        label,
                        golden=text if is_golden else None,
                        candidate=None if is_golden else text,
                    )
                )
        report.diffs = report.diffs[: opts.max_samples]


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def compare_dataset(
    report: Report,
    g_files: dict[str, Path],
    c_files: dict[str, Path],
    opts: CompareOptions,
) -> Report:
    """数据集级对比入口；结果写入并返回 report。"""
    report.mode = opts.align
    report.dataset_file_count_golden = len(g_files)
    report.dataset_file_count_candidate = len(c_files)
    report.rows_golden = _sum_rows(g_files)
    report.rows_candidate = _sum_rows(c_files)

    if not g_files:
        report.error = "金标路径下没有 parquet 文件"
        return report
    if not c_files:
        report.error = "候选路径下没有 parquet 文件"
        return report

    g_schema = _validate_side(report, g_files, opts, "金标")
    if g_schema is None:
        return report
    c_schema = _validate_side(report, c_files, opts, "候选")
    if c_schema is None:
        return report

    pairs, schema_ok, diffs = _compare_schemas("<dataset>", g_schema, c_schema, opts)
    if diffs:
        report.schema_mismatch_files += 1
        report.files.append(
            FileResult(file="<dataset>", schema_ok=schema_ok, status="inconsistent", diffs=diffs)
        )
        if not schema_ok:
            return report

    if not _check_dataset_types(report, g_schema, opts):
        return report

    try:
        con = _connect(opts)
    except RuntimeError as exc:
        report.error = str(exc)
        return report

    try:
        if opts.align == "key":
            _compare_key(con, report, sorted(g_files.values()), sorted(c_files.values()),
                         g_schema, pairs, opts)
        else:
            _compare_multiset(con, report, sorted(g_files.values()), sorted(c_files.values()),
                              g_schema, pairs, opts)
    except Exception as exc:  # duckdb.Error 或其它执行错误
        report.error = f"DuckDB 执行失败: {type(exc).__name__}: {exc}"
        return report
    finally:
        try:
            con.close()
        except Exception:  # pragma: no cover
            pass

    _add_dataset_result(report, g_schema)
    return report

