"""Gói benchmark đối chứng hiệu năng giữa kiến trúc đề xuất (DuckDB + Parquet + Incremental)
và kiến trúc cơ sở (Pandas + CSV + Full Reload) cho pipeline DA-DE01.
"""

from src.bench.baseline_pandas import run_pandas_full_baseline
from src.bench.runner import run_benchmark_suite

__all__ = ["run_pandas_full_baseline", "run_benchmark_suite"]
