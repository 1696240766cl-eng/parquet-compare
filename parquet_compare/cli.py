"""parquet_compare 命令行入口。

    python -m parquet_compare <金标路径> <候选路径> [选项]

退出码: 0=完全一致, 1=存在差异, 2=参数/IO 错误。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .compare import CompareOptions, Report, compare_paths

EXIT_OK = 0
EXIT_DIFF = 1
EXIT_ERROR = 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="parquet_compare",
        description="对比两份 parquet 数据（单文件或目录树），以金标为基准逐行逐列校验。",
    )
    parser.add_argument("golden", help="金标路径：原始代码产出的 parquet 文件或目录")
    parser.add_argument("candidate", help="候选路径：修改后代码产出的 parquet 文件或目录")
    parser.add_argument("--batch-size", type=int, default=131_072,
                        help="每次读取的行数（默认 131072；只影响内存/速度）")
    parser.add_argument("--float-tol", type=float, default=0.0,
                        help="浮点绝对容差，默认 0 表示要求完全相等")
    parser.add_argument("--no-nan-equal", action="store_true",
                        help="默认 NaN==NaN 视为相等；加此参数则要求 NaN 也按位比较")
    parser.add_argument("--max-samples", type=int, default=20,
                        help="最多输出多少条具体差异样本（默认 20）")
    parser.add_argument("--ignore-columns", default="",
                        help="忽略的列名，逗号分隔")
    parser.add_argument("--ignore-column-order", action="store_true",
                        help="忽略列顺序差异（同名列仍逐列比较）")
    parser.add_argument("--ignore-nullability", action="store_true",
                        help="忽略列可空性（nullable）差异")
    parser.add_argument("--type-mode", choices=["exact", "lossless"], default="exact",
                        help="exact=Arrow 类型完全一致；lossless=string/large_string 等等价族视为一致")
    # ---- 大数据场景 ----
    parser.add_argument("--align", choices=["position", "key", "multiset"], default="position",
                        help="position=按文件/位置（默认）；key=按主键对齐；multiset=按行多重集（后两者用 DuckDB，忽略文件切分与行顺序）")
    parser.add_argument("--key-cols", default="",
                        help="--align key 时的主键列，逗号分隔（如 id,dt）")
    parser.add_argument("--workers", type=int, default=0,
                        help="position 模式文件对并行数；0=自动（min(CPU, 文件数, 8)）")
    parser.add_argument("--no-fast-path", action="store_true",
                        help="关闭字节级相同文件的快速跳过（默认开启：字节相同则不解码）")
    parser.add_argument("--duckdb-memory", default=None,
                        help="key/multiset 模式 DuckDB 内存上限，如 4GB")
    parser.add_argument("--duckdb-temp", default=None,
                        help="key/multiset 模式 DuckDB 溢出临时目录（大表 join/去重需要可写目录）")
    parser.add_argument("--no-progress", action="store_true",
                        help="不打印进度")
    parser.add_argument("--json", dest="json_path", default=None,
                        help="把完整报告写成 JSON 文件")
    parser.add_argument("--quiet", action="store_true",
                        help="只输出最终结论，不逐文件打印")
    return parser


def render_report(report: Report, opts: CompareOptions, quiet: bool = False) -> str:
    """把报告渲染成便于人读的中文文本。"""
    lines: list[str] = []
    if report.error:
        return f"[错误] {report.error}"

    if report.mode == "position":
        lines.append(f"模式: position（按文件/位置逐行逐列）")
        lines.append(
            f"文件: 对比 {report.files_compared} 对 | 缺失 {len(report.file_missing)} | "
            f"多余 {len(report.file_extra)} | 读取错误 {report.error_files} | "
            f"字节相同跳过 {report.identical_files}"
        )
    else:
        lines.append(f"模式: {report.mode}（数据集级，DuckDB，忽略文件切分与行顺序）")
        lines.append(
            f"数据集文件: 金标 {report.dataset_file_count_golden} 个 / "
            f"候选 {report.dataset_file_count_candidate} 个 | 读取错误 {report.error_files}"
        )
    lines.append(
        f"行数: 金标 {report.rows_golden:,} | 候选 {report.rows_candidate:,}"
    )
    lines.append(
        f"差异: schema 不一致 {report.schema_mismatch_files} 个文件 | "
        f"行数不一致 {report.row_count_mismatch_files} 个文件 | "
        f"单元格 {report.total_value_diffs + report.total_null_diffs:,} 处"
        f"（值 {report.total_value_diffs:,} / null {report.total_null_diffs:,}）"
    )
    if report.mode != "position":
        lines.append(
            f"行级差异: 仅金标 {report.rows_only_golden:,} 行 | 仅候选 {report.rows_only_candidate:,} 行"
        )

    if not quiet:
        for f in report.files:
            if f.status in ("ok", "inconsistent"):
                if f.status == "ok" and not f.diffs:
                    continue
                lines.append(
                    f"[差异] {f.file}  行 {f.rows_golden:,}/{f.rows_candidate:,}  "
                    f"列 {f.columns}  schema={'ok' if f.schema_ok else '不一致'}"
                )
                for d in f.diffs[:20]:
                    lines.append(f"    - {_render_diff(d)}")
            elif f.status == "missing":
                lines.append(f"[缺失] {f.file}  金标有、候选没有")
            elif f.status == "extra":
                lines.append(f"[多余] {f.file}  候选有、金标没有")
            elif f.status == "error":
                lines.append(f"[错误] {f.file}: {f.error}")

    if report.column_stats:
        lines.append("列级差异(按差异数降序):")
        ranked = sorted(
            report.column_stats.items(),
            key=lambda kv: kv[1]["value_diffs"] + kv[1]["null_diffs"],
            reverse=True,
        )
        for name, stats in ranked[:20]:
            lines.append(
                f"    {name}: 值 {stats['value_diffs']:,} / null {stats['null_diffs']:,} "
                f"（{stats['files']} 个文件）"
            )

    if report.diffs:
        lines.append(f"差异样本（最多 {opts.max_samples} 条）:")
        for d in report.diffs:
            lines.append(f"    {_render_diff(d)}")

    lines.append("")
    lines.append("结论: " + ("一致" if report.consistent else "不一致"))
    return "\n".join(lines)


def _render_diff(d) -> str:
    location = d.file
    if d.row is not None:
        location += f" 行 {d.row:,}"
    if getattr(d, "key", None):
        location += f" 键 {d.key}"
    if d.column:
        location += f" 列 {d.column}"
    text = f"{location}: {d.detail}"
    if d.golden is not None or d.candidate is not None:
        text += f" | 金标={d.golden} 候选={d.candidate}"
    return text


def main(argv: list[str] | None = None) -> int:
    # Windows 控制台默认 GBK，统一按 UTF-8 输出，避免中文/符号报 UnicodeEncodeError
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:  # pragma: no cover
                pass
    args = build_parser().parse_args(argv)
    ignore_columns = tuple(
        c.strip() for c in args.ignore_columns.split(",") if c.strip()
    )
    key_columns = tuple(c.strip() for c in args.key_cols.split(",") if c.strip())
    if args.align == "key" and not key_columns:
        print("[错误] --align key 需要同时提供 --key-cols", file=sys.stderr)
        return EXIT_ERROR
    if args.align != "key" and key_columns:
        print("[错误] --key-cols 只在 --align key 时有效", file=sys.stderr)
        return EXIT_ERROR

    def progress(done: int, total: int, _rg: int, _rc: int) -> None:
        if args.quiet or args.no_progress:
            return
        print(f"\r[进度] 文件 {done}/{total}", end="", file=sys.stderr, flush=True)

    opts = CompareOptions(
        batch_size=args.batch_size,
        float_tol=args.float_tol,
        nan_equal=not args.no_nan_equal,
        max_samples=args.max_samples,
        ignore_columns=ignore_columns,
        ignore_column_order=args.ignore_column_order,
        ignore_nullability=args.ignore_nullability,
        type_mode=args.type_mode,
        align=args.align,
        key_columns=key_columns,
        workers=args.workers,
        fast_path=not args.no_fast_path,
        duckdb_memory=args.duckdb_memory,
        duckdb_temp=args.duckdb_temp,
        progress_cb=progress,
    )

    print("Parquet 一致性对比")
    print(f"  金标: {Path(args.golden)}")
    print(f"  候选: {Path(args.candidate)}")
    print(f"  模式: {args.align}" + (f"（主键: {','.join(key_columns)}）" if key_columns else ""))
    print()

    try:
        report = compare_paths(args.golden, args.candidate, opts)
    except KeyboardInterrupt:
        print("\n[中断] 用户取消", file=sys.stderr)
        return 130
    if not args.quiet and not args.no_progress:
        print(file=sys.stderr)  # 进度行收尾

    print(render_report(report, opts, quiet=args.quiet))

    if args.json_path:
        out = Path(args.json_path)
        try:
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(
                json.dumps(report.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
            )
            if not args.quiet:
                print(f"\nJSON 报告: {out}")
        except OSError as exc:
            # JSON 是辅助产物：写失败不改变本次对比结论。
            # 集成方（DSH 插件）子进程可能对系统临时目录无写权限，因此这里只告警。
            if not args.quiet:
                print(f"[!] 写 JSON 报告失败: {exc}", file=sys.stderr)

    if report.error:
        return EXIT_ERROR
    return EXIT_OK if report.consistent else EXIT_DIFF


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
