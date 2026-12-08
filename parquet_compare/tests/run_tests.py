"""parquet_compare 自测：不依赖 pytest，直接 python tests/run_tests.py 即可。

覆盖：schema/类型、null、NaN、浮点容差、行数、列顺序、多文件、批次对齐、嵌套类型。
"""

from __future__ import annotations

import sys
import tempfile
import traceback
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from parquet_compare import CompareOptions, compare_paths  # noqa: E402


# --------------------------------------------------------------------------- #
# 工具
# --------------------------------------------------------------------------- #
ROOT = Path(tempfile.mkdtemp(prefix="pc-tests-"))


def write(path: Path, table: pa.Table, row_group_size: int | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, row_group_size=row_group_size)
    return path


def pair(name: str) -> tuple[Path, Path]:
    base = ROOT / name
    return base / "golden", base / "candidate"


def check(cond: bool, message: str) -> None:
    if not cond:
        raise AssertionError(message)


def table(*columns: pa.Array, names: list[str] | None = None) -> pa.Table:
    names = names or [f"c{i}" for i in range(len(columns))]
    return pa.Table.from_arrays(list(columns), names=names)


# --------------------------------------------------------------------------- #
# 测试
# --------------------------------------------------------------------------- #
def test_identical_single_file() -> None:
    g, c = pair("identical")
    t = table(pa.array([1, 2, 3], type=pa.int64()), pa.array(["a", "b", "c"]))
    write(g / "x.parquet", t)
    write(c / "x.parquet", t)
    report = compare_paths(g, c)
    check(report.consistent, f"应一致，实际: {report.to_dict()['summary']}")
    check(report.total_value_diffs == 0, "不应有值差异")


def test_value_diff_row_index() -> None:
    g, c = pair("value")
    gt = table(pa.array([1, 2, 3, 4], type=pa.int64()), names=["a"])
    ct = table(pa.array([1, 2, 99, 4], type=pa.int64()), names=["a"])
    write(g / "x.parquet", gt, row_group_size=2)
    write(c / "x.parquet", ct, row_group_size=3)
    report = compare_paths(g, c, CompareOptions(batch_size=2))
    check(not report.consistent, "应判定不一致")
    check(report.total_value_diffs == 1, f"值差异应为1，实际 {report.total_value_diffs}")
    check(len(report.diffs) == 1, f"样本应为1，实际 {len(report.diffs)}")
    d = report.diffs[0]
    check(d.row == 2, f"差异行号应为2，实际 {d.row}")
    check(d.column == "a", f"差异列应为 a，实际 {d.column}")
    check(d.golden == "3" and d.candidate == "99", f"值渲染异常: {d}")


def test_null_vs_value() -> None:
    g, c = pair("null")
    write(g / "x.parquet", table(pa.array([1, None, 3], type=pa.int64()), names=["a"]))
    write(c / "x.parquet", table(pa.array([1, 2, 3], type=pa.int64()), names=["a"]))
    report = compare_paths(g, c)
    check(report.total_null_diffs == 1, f"null 差异应为1，实际 {report.total_null_diffs}")
    check(report.total_value_diffs == 0, "值差异应为0")


def test_nan_equal_default() -> None:
    g, c = pair("nan")
    t = table(pa.array([1.0, float("nan"), None], type=pa.float64()), names=["a"])
    write(g / "x.parquet", t)
    write(c / "x.parquet", t)
    check(compare_paths(g, c).consistent, "NaN 默认应视为相等")

    report = compare_paths(g, c, CompareOptions(nan_equal=False))
    check(not report.consistent, "关闭 NaN 相等后应不一致")
    check(report.total_value_diffs == 1, f"NaN vs NaN 关闭相等后应记 1 处值差异，"
          f"实际值={report.total_value_diffs} null={report.total_null_diffs}")


def test_float_tolerance() -> None:
    g, c = pair("float")
    write(g / "x.parquet", table(pa.array([1.0, 2.0], type=pa.float64()), names=["a"]))
    write(c / "x.parquet", table(pa.array([1.0 + 1e-9, 2.0], type=pa.float64()), names=["a"]))
    check(not compare_paths(g, c).consistent, "默认精确比较应不一致")
    check(
        compare_paths(g, c, CompareOptions(float_tol=1e-6)).consistent,
        "容差内应一致",
    )


def test_type_mismatch() -> None:
    g, c = pair("types")
    write(g / "x.parquet", table(pa.array([1, 2], type=pa.int64()), names=["a"]))
    write(c / "x.parquet", table(pa.array([1, 2], type=pa.int32()), names=["a"]))
    report = compare_paths(g, c)
    check(not report.consistent, "类型不一致必须判定不一致")
    check(report.schema_mismatch_files == 1, "应记录 1 个 schema 不一致文件")
    detail = " ".join(d.detail for d in report.files[0].diffs)
    check("列类型不一致" in detail, f"应报告类型不一致: {detail}")


def test_type_family_lossless() -> None:
    g, c = pair("types-family")
    write(g / "x.parquet", table(pa.array(["a", "b"], type=pa.string()), names=["a"]))
    write(c / "x.parquet", table(pa.array(["a", "b"], type=pa.large_string()), names=["a"]))
    check(not compare_paths(g, c).consistent, "exact 模式下 string/large_string 应不一致")
    check(
        compare_paths(g, c, CompareOptions(type_mode="lossless")).consistent,
        "lossless 模式应视为一致",
    )


def test_row_count_mismatch() -> None:
    g, c = pair("rows")
    write(g / "x.parquet", table(pa.array([1, 2, 3], type=pa.int64()), names=["a"]))
    write(c / "x.parquet", table(pa.array([1, 2], type=pa.int64()), names=["a"]))
    report = compare_paths(g, c)
    check(not report.consistent, "行数不一致应判定不一致")
    check(report.row_count_mismatch_files == 1, "应记录行数不一致")
    check(report.rows_golden == 3 and report.rows_candidate == 2, "行数统计错误")


def test_column_order() -> None:
    g, c = pair("order")
    write(g / "x.parquet", table(pa.array([1]), pa.array(["a"]), names=["a", "b"]))
    write(c / "x.parquet", table(pa.array(["a"]), pa.array([1]), names=["b", "a"]))
    report = compare_paths(g, c)
    check(not report.consistent, "列顺序不同应不一致")
    check(
        compare_paths(g, c, CompareOptions(ignore_column_order=True)).consistent,
        "忽略列顺序后应一致",
    )


def test_directory_missing_extra() -> None:
    g, c = pair("tree")
    base = table(pa.array([1], type=pa.int64()), names=["a"])
    write(g / "p1" / "part-0.parquet", base)
    write(g / "p2" / "part-0.parquet", base)
    write(c / "p1" / "part-0.parquet", base)
    write(c / "p3" / "part-0.parquet", base)
    report = compare_paths(g, c)
    check(not report.consistent, "缺文件/多文件应不一致")
    check(report.file_missing == ["p2/part-0.parquet"], f"缺失列表异常: {report.file_missing}")
    check(report.file_extra == ["p3/part-0.parquet"], f"多余列表异常: {report.file_extra}")


def test_ignore_columns() -> None:
    g, c = pair("ignore")
    write(
        g / "x.parquet",
        table(pa.array([1, 2], type=pa.int64()), pa.array([10, 20], type=pa.int64()),
              names=["a", "volatile"]),
    )
    write(
        c / "x.parquet",
        table(pa.array([1, 2], type=pa.int64()), pa.array([11, 21], type=pa.int64()),
              names=["a", "volatile"]),
    )
    check(not compare_paths(g, c).consistent, "不同列应不一致")
    check(
        compare_paths(g, c, CompareOptions(ignore_columns=("volatile",))).consistent,
        "忽略列后应一致",
    )


def test_nested_list_fallback() -> None:
    g, c = pair("nested")
    write(
        g / "x.parquet",
        table(pa.array([[1, 2], [3]], type=pa.list_(pa.int64())), names=["a"]),
    )
    write(
        c / "x.parquet",
        table(pa.array([[1, 2], [4]], type=pa.list_(pa.int64())), names=["a"]),
    )
    report = compare_paths(g, c)
    check(not report.consistent, "嵌套列值不同应不一致")
    check(report.total_value_diffs == 1, f"应为1处差异，实际 {report.total_value_diffs}")


def test_timestamp_timezone() -> None:
    g, c = pair("ts")
    arr = pa.array(
        [1_700_000_000_000_000, None], type=pa.timestamp("us", tz="UTC")
    )
    write(g / "x.parquet", table(arr, names=["ts"]))
    write(c / "x.parquet", table(arr, names=["ts"]))
    check(compare_paths(g, c).consistent, "同一时区时间戳应一致")

    # 同一时刻、不同时区：Arrow 类型不同，必须报类型不一致
    other = pa.array([1_700_000_000_000_000, None], type=pa.timestamp("us", tz="Asia/Shanghai"))
    write(c / "x.parquet", table(other, names=["ts"]))
    report = compare_paths(g, c)
    check(not report.consistent, "时区不一致必须报 schema 差异")
    check(report.schema_mismatch_files == 1, "应记录 schema 不一致")


def test_nullable_mismatch() -> None:
    g, c = pair("nullable")
    schema = pa.schema([pa.field("a", pa.int64(), nullable=False)])
    strict = pa.Table.from_arrays([pa.array([1, 2])], schema=schema)
    loose = pa.Table.from_arrays([pa.array([1, 2])], names=["a"])
    write(g / "x.parquet", strict)
    write(c / "x.parquet", loose)
    report = compare_paths(g, c)
    details = " ".join(d.detail for f in report.files for d in f.diffs)
    check(not report.consistent, "可空性不一致应判定不一致")
    check("可空性" in details, f"应报告可空性差异: {details}")
    check(
        compare_paths(g, c, CompareOptions(ignore_nullability=True)).consistent,
        "忽略可空性后应一致",
    )


def test_empty_file() -> None:
    g, c = pair("empty")
    t = table(pa.array([], type=pa.int64()), names=["a"])
    write(g / "x.parquet", t)
    write(c / "x.parquet", t)
    report = compare_paths(g, c)
    check(report.consistent, "两边都为空应一致")


def test_max_samples_truncation() -> None:
    g, c = pair("samples")
    write(g / "x.parquet", table(pa.array(list(range(10)), type=pa.int64()), names=["a"]))
    write(c / "x.parquet", table(pa.array(list(range(100, 110)), type=pa.int64()), names=["a"]))
    report = compare_paths(g, c, CompareOptions(max_samples=3, batch_size=4))
    check(report.total_value_diffs == 10, f"差异应精确为10，实际 {report.total_value_diffs}")
    check(len(report.diffs) == 3, f"样本应截断为3，实际 {len(report.diffs)}")


def test_batch_alignment() -> None:
    """两个文件 row group 不同、batch_size 更小，行号仍必须准确。"""
    g, c = pair("align")
    values = list(range(20))
    changed = list(range(20))
    changed[13] = 999
    write(g / "x.parquet", table(pa.array(values, type=pa.int64()), names=["a"]),
          row_group_size=3)
    write(c / "x.parquet", table(pa.array(changed, type=pa.int64()), names=["a"]),
          row_group_size=7)
    report = compare_paths(g, c, CompareOptions(batch_size=2))
    check(report.total_value_diffs == 1, f"应为1处差异，实际 {report.total_value_diffs}")
    check(report.diffs[0].row == 13, f"行号应为13，实际 {report.diffs[0].row}")


def test_cli_exit_codes() -> None:
    from parquet_compare.cli import main

    g, c = pair("cli")
    write(g / "x.parquet", table(pa.array([1], type=pa.int64()), names=["a"]))
    write(c / "x.parquet", table(pa.array([1], type=pa.int64()), names=["a"]))
    check(main([str(g), str(c), "--quiet"]) == 0, "一致时应返回 0")
    write(c / "x.parquet", table(pa.array([2], type=pa.int64()), names=["a"]))
    check(main([str(g), str(c), "--quiet"]) == 1, "不一致时应返回 1")
    check(main([str(g), str(ROOT / "nope")]) == 2, "路径不存在应返回 2")


def test_json_report_write_failure_keeps_verdict() -> None:
    """JSON 写失败不能把"一致/不一致"的结论改掉（插件子进程可能无临时目录写权限）。"""
    from parquet_compare.cli import main

    g, c = pair("json-fail")
    write(g / "x.parquet", table(pa.array([1], type=pa.int64()), names=["a"]))
    write(c / "x.parquet", table(pa.array([1], type=pa.int64()), names=["a"]))
    blocker = ROOT / "json-blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    bad_json = blocker / "report.json"  # 父路径是文件 → 必然写失败
    check(main([str(g), str(c), "--json", str(bad_json), "--quiet"]) == 0,
          "JSON 写失败不应改变一致结论")
    good = ROOT / "reports" / "ok.json"
    check(main([str(g), str(c), "--json", str(good), "--quiet"]) == 0, "写成功应返回 0")
    check(good.is_file(), "JSON 报告应落盘")
    import json as _json
    data = _json.loads(good.read_text(encoding="utf-8"))
    check(data["consistent"] is True, "JSON 报告结论应为一致")


# --------------------------------------------------------------------------- #
# runner
# --------------------------------------------------------------------------- #
def main() -> int:
    tests = [
        (name, fn)
        for name, fn in sorted(globals().items())
        if name.startswith("test_") and callable(fn)
    ]
    failed = 0
    for name, fn in tests:
        try:
            fn()
            print(f"[PASS] {name}")
        except Exception:
            failed += 1
            print(f"[FAIL] {name}")
            traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} 通过")
    # 清理本次测试产物；DSH 沙箱下 TEMP 可能指向工作区，避免留下目录
    import shutil
    shutil.rmtree(ROOT, ignore_errors=True)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
