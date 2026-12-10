"""Parquet 数据一致性对比（金标 vs 候选）。

典型用法::

    python -m parquet_compare D:/data/stage_old D:/data/stage_new --json diff.json

作为库::

    from parquet_compare import CompareOptions, compare_paths
    report = compare_paths("golden", "candidate", CompareOptions(float_tol=1e-9))
"""

from .compare import (
    CompareOptions,
    Diff,
    FileResult,
    Report,
    compare_paths,
    discover_parquet,
    report_json,
)

__version__ = "0.2.0"

__all__ = [
    "CompareOptions",
    "Diff",
    "FileResult",
    "Report",
    "compare_paths",
    "discover_parquet",
    "report_json",
    "__version__",
]
