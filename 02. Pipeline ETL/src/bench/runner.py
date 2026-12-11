from contextlib import contextmanager
from dataclasses import replace
import gc
import gzip
from pathlib import Path
import shutil
import tempfile
import threading
import time
from typing import Callable, Iterator, Sequence
import uuid

import duckdb
import matplotlib

# Bắt buộc chọn backend Agg không giao diện trước khi import pyplot để chạy an toàn trên CLI/CI
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
import psutil  # noqa: E402

from src.bench.baseline_pandas import run_pandas_full_baseline  # noqa: E402
from src.config import PipelineConfig  # noqa: E402
from src.ingest import parse_file_metadata  # noqa: E402
from src.pipeline import run_pipeline  # noqa: E402


def _sql_path(path: Path) -> str:
    """Chuẩn hóa đường dẫn sang POSIX và thoát dấu nháy đơn để an toàn trong SQL DuckDB trên Windows."""
    return path.as_posix().replace("'", "''")


def _dir_size_bytes(directory: Path) -> int:
    """Tính tổng dung lượng byte của toàn bộ tệp bên trong thư mục."""
    if not directory.exists():
        return 0
    return sum(p.stat().st_size for p in directory.rglob("*") if p.is_file())


def _make_isolated_config(base_cfg: PipelineConfig, work_root: Path) -> PipelineConfig:
    """Tạo PipelineConfig cô lập thư mục làm việc trong `work_root`, dùng chung `raw_dir` nguồn."""
    staging_dir = work_root / "staging"
    mart_dir = work_root / "mart"
    quarantine_dir = work_root / "quarantine"
    db_path = work_root / "pipeline_meta.duckdb"
    for d in (staging_dir, mart_dir, quarantine_dir):
        d.mkdir(parents=True, exist_ok=True)
    return replace(
        base_cfg,
        staging_dir=staging_dir,
        mart_dir=mart_dir,
        quarantine_dir=quarantine_dir,
        db_path=db_path,
    )


def _measure_with_rss(fn: Callable[[], dict[str, int | float]]) -> tuple[dict[str, int | float], float, float]:
    """Thực thi `fn()` đồng thời lấy mẫu RSS mỗi 25 ms bằng luồng nền psutil."""
    gc.collect()
    process = psutil.Process()
    peak_rss = process.memory_info().rss
    stop_event = threading.Event()
    rss_lock = threading.Lock()

    def _sample_rss() -> None:
        nonlocal peak_rss
        while not stop_event.wait(0.025):
            current_rss = process.memory_info().rss
            with rss_lock:
                if current_rss > peak_rss:
                    peak_rss = current_rss

    sampler = threading.Thread(target=_sample_rss, daemon=True)
    sampler.start()

    start_time = time.perf_counter()
    try:
        result = fn()
    finally:
        elapsed_sec = time.perf_counter() - start_time
        final_rss = process.memory_info().rss
        with rss_lock:
            if final_rss > peak_rss:
                peak_rss = final_rss
        stop_event.set()
        sampler.join(timeout=1.0)

    peak_rss_mb = peak_rss / (1024.0 * 1024.0)
    return result, elapsed_sec, peak_rss_mb


def _find_bybit_oct_file(raw_dir: Path, symbols: Sequence[str]) -> Path:
    """Tìm một tệp ngày Bybit thuộc tháng `2025-10` trong `raw_dir` để phục vụ kịch bản S4."""
    target_symbols = set(symbols)
    candidates: list[Path] = []
    for path in raw_dir.rglob("*.csv.gz"):
        if not path.is_file():
            continue
        try:
            venue, symbol, _, ym = parse_file_metadata(path)
        except ValueError:
            continue
        if venue == "bybit" and symbol in target_symbols and ym == "2025-10":
            candidates.append(path)

    if not candidates:
        raise FileNotFoundError(
            f"Không tìm thấy tệp Bybit tháng 2025-10 nào trong {raw_dir} cho symbols={list(symbols)}"
        )
    candidates.sort(key=lambda p: p.as_posix())
    return candidates[0]


@contextmanager
def _temporary_bybit_delta(bybit_file: Path) -> Iterator[None]:
    """Sao lưu tệp Bybit `.csv.gz`, nối thêm 1 dòng hợp lệ và khôi phục nguyên trạng trong `finally`."""
    original_bytes = bybit_file.read_bytes()
    try:
        with gzip.open(bybit_file, "rt", encoding="utf-8", newline="") as fh:
            lines = fh.readlines()

        if not lines:
            raise ValueError(f"Tệp Bybit rỗng không thể tạo delta S4: {bybit_file}")

        header = [col.strip() for col in lines[0].strip().split(",")]
        eol = "\r\n" if lines[0].endswith("\r\n") else "\n"
        _, symbol, period, _ = parse_file_metadata(bybit_file)
        # Lấy mốc timestamp đầu ngày (2025-10-10 12:00:00 UTC) bảo đảm nằm trọn trong 2025-10
        row_map = {
            "timestamp": "1760097600.123",
            "symbol": symbol,
            "side": "Buy",
            "size": "0.100",
            "price": "115000.00",
            "tickDirection": "PlusTick",
            "trdMatchID": f"s4-delta-{uuid.uuid4().hex[:10]}",
            "grossValue": "11500.0",
            "homeNotional": "0.1",
            "foreignNotional": "11500.0",
            "RPI": "0",
        }
        new_line = ",".join(row_map.get(col, "0") for col in header) + eol

        with gzip.open(bybit_file, "wt", encoding="utf-8", newline="") as fh:
            fh.writelines(lines)
            if lines and not lines[-1].endswith(("\n", "\r")):
                fh.write(eol)
            fh.write(new_line)

        yield
    finally:
        # Khôi phục chính xác từng byte của tệp gốc dù kịch bản có lỗi hay thành công
        bybit_file.write_bytes(original_bytes)


def _measure_compression_codecs(
    staging_parquet_dir: Path,
    staging_csv_dir: Path,
) -> pd.DataFrame:
    """So sánh dung lượng thực tế giữa CSV, Parquet Snappy và Parquet ZSTD trên tập dữ liệu S2."""
    csv_bytes = _dir_size_bytes(staging_csv_dir)
    zstd_bytes = _dir_size_bytes(staging_parquet_dir)

    snappy_bytes = 0
    parquet_files = sorted(staging_parquet_dir.glob("venue=*/symbol=*/year_month=*/*.parquet"))
    if parquet_files:
        with tempfile.TemporaryDirectory(prefix="bench_snappy_") as tmp_snappy:
            snappy_root = Path(tmp_snappy)
            conn = duckdb.connect(":memory:")
            try:
                for idx, pq_path in enumerate(parquet_files):
                    out_pq = snappy_root / f"part_{idx}.parquet"
                    conn.execute(
                        f"COPY (SELECT * FROM read_parquet('{_sql_path(pq_path)}')) "
                        f"TO '{_sql_path(out_pq)}' (FORMAT PARQUET, COMPRESSION SNAPPY)"
                    )
            finally:
                conn.close()
            snappy_bytes = _dir_size_bytes(snappy_root)

    rows = []
    for codec, size_b in (
        ("csv", csv_bytes),
        ("parquet_snappy", snappy_bytes),
        ("parquet_zstd", zstd_bytes),
    ):
        ratio = round(csv_bytes / size_b, 2) if size_b > 0 else 0.0
        rows.append({"codec": codec, "bytes": int(size_b), "ratio_vs_csv": ratio})
    return pd.DataFrame(rows)


def _render_comparison_chart(df: pd.DataFrame, out_chart: Path) -> None:
    """Vẽ biểu đồ 3 panel so sánh trung vị Elapsed Time, Peak RSS và Storage Size qua S1–S4."""
    out_chart.parent.mkdir(parents=True, exist_ok=True)
    med = (
        df.groupby(["scenario", "approach"], as_index=False)[["elapsed_sec", "peak_rss_mb", "storage_mb"]]
        .median()
    )

    scenarios = ["S1", "S2", "S3", "S4"]
    approaches = ["proposed_duckdb_parquet", "baseline_pandas_csv"]
    labels = {
        "proposed_duckdb_parquet": "Proposed (DuckDB + Parquet)",
        "baseline_pandas_csv": "Baseline (Pandas + CSV)",
    }
    colors = {
        "proposed_duckdb_parquet": "#1f77b4",
        "baseline_pandas_csv": "#d62728",
    }

    fig, axes = plt.subplots(1, 3, figsize=(15, 4.8))
    metrics = [
        ("elapsed_sec", "Elapsed Time (s)", "Thời gian thực thi (s) — thấp hơn tốt hơn"),
        ("peak_rss_mb", "Peak RSS (MB)", "Đỉnh bộ nhớ RSS (MB) — thấp hơn tốt hơn"),
        ("storage_mb", "Storage (MB)", "Dung lượng lưu trữ (MB) — thấp hơn tốt hơn"),
    ]

    x = list(range(len(scenarios)))
    width = 0.36

    for ax, (col, ylabel, title) in zip(axes, metrics):
        for idx, app in enumerate(approaches):
            vals = []
            for sc in scenarios:
                sub = med[(med["scenario"] == sc) & (med["approach"] == app)]
                vals.append(float(sub[col].iloc[0]) if not sub.empty else 0.0)
            offset = (-width / 2) if idx == 0 else (width / 2)
            positions = [pos + offset for pos in x]
            bars = ax.bar(positions, vals, width=width, label=labels[app], color=colors[app], alpha=0.9)
            for bar, val in zip(bars, vals):
                ax.text(
                    bar.get_x() + bar.get_width() / 2.0,
                    bar.get_height(),
                    f"{val:.2f}",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                )

        ax.set_xticks(x)
        ax.set_xticklabels(scenarios)
        ax.set_ylabel(ylabel)
        ax.set_title(title, fontsize=10)
        ax.grid(axis="y", linestyle="--", alpha=0.35)

    axes[0].legend(loc="upper left", fontsize=8)
    fig.suptitle("DA-DE01 Benchmark S1–S4: DuckDB + Parquet Incremental vs. Pandas + CSV Full Reload", fontsize=12)
    fig.tight_layout()
    fig.savefig(out_chart, dpi=150, bbox_inches="tight")
    plt.close(fig)


def run_benchmark_suite(
    cfg: PipelineConfig,
    *,
    repeats: int = 3,
    symbols: Sequence[str] = ("BTCUSDT",),
    out_csv: Path,
    out_chart: Path,
    compression_csv: Path | None = None,
) -> pd.DataFrame:
    """Chạy bộ benchmark đối chứng S1–S4 cho cả 2 phương án và xuất CSV + biểu đồ PNG."""
    if repeats < 1:
        raise ValueError(f"repeats phải >= 1, nhận được: {repeats}")

    comp_out = compression_csv if compression_csv is not None else out_csv.with_name("compression_benchmark.csv")
    bybit_oct_file = _find_bybit_delta_target = _find_bybit_oct_file(cfg.raw_dir, symbols)

    records: list[dict[str, object]] = []
    comp_df: pd.DataFrame | None = None

    for rep in range(1, repeats + 1):
        with tempfile.TemporaryDirectory(prefix=f"bench_rep{rep}_") as rep_dir_str:
            rep_root = Path(rep_dir_str)

            # ------------------------------------------------------------------
            # Nhánh 1: Phương án đề xuất (DuckDB + Parquet + Incremental)
            # Chạy trước Pandas để không bị kế thừa đỉnh RSS từ các DataFrame lớn
            # ------------------------------------------------------------------
            prop_s1_cfg = _make_isolated_config(cfg, rep_root / "prop_s1")
            prop_s2_cfg = _make_isolated_config(cfg, rep_root / "prop_s2")

            def _run_prop_s1() -> dict[str, int | float]:
                s = run_pipeline(prop_s1_cfg, from_ym="2025-09", to_ym="2025-09", mode="incremental", symbols=symbols)
                return {
                    "files_loaded": sum(1 for o in s.outcomes if o.action == "loaded"),
                    "rows_loaded": sum(o.valid_rows for o in s.outcomes if o.action == "loaded"),
                    "storage_bytes": _dir_size_bytes(prop_s1_cfg.staging_dir) + _dir_size_bytes(prop_s1_cfg.mart_dir),
                }

            def _run_prop_s2() -> dict[str, int | float]:
                files_total = 0
                rows_total = 0
                for ym in ("2025-09", "2025-10", "2025-11"):
                    s = run_pipeline(prop_s2_cfg, from_ym=ym, to_ym=ym, mode="incremental", symbols=symbols)
                    files_total += sum(1 for o in s.outcomes if o.action == "loaded")
                    rows_total += sum(o.valid_rows for o in s.outcomes if o.action == "loaded")
                return {
                    "files_loaded": files_total,
                    "rows_loaded": rows_total,
                    "storage_bytes": _dir_size_bytes(prop_s2_cfg.staging_dir) + _dir_size_bytes(prop_s2_cfg.mart_dir),
                }

            def _run_prop_s3() -> dict[str, int | float]:
                s = run_pipeline(prop_s2_cfg, from_ym="2025-09", to_ym="2025-11", mode="incremental", symbols=symbols)
                return {
                    "files_loaded": sum(1 for o in s.outcomes if o.action == "loaded"),
                    "rows_loaded": sum(o.valid_rows for o in s.outcomes if o.action == "loaded"),
                    "storage_bytes": _dir_size_bytes(prop_s2_cfg.staging_dir) + _dir_size_bytes(prop_s2_cfg.mart_dir),
                }

            def _run_prop_s4() -> dict[str, int | float]:
                with _temporary_bybit_delta(bybit_oct_file):
                    s = run_pipeline(prop_s2_cfg, from_ym="2025-09", to_ym="2025-11", mode="incremental", symbols=symbols)
                return {
                    "files_loaded": sum(1 for o in s.outcomes if o.action == "loaded"),
                    "rows_loaded": sum(o.valid_rows for o in s.outcomes if o.action == "loaded"),
                    "storage_bytes": _dir_size_bytes(prop_s2_cfg.staging_dir) + _dir_size_bytes(prop_s2_cfg.mart_dir),
                }

            for sc_name, fn in (
                ("S1", _run_prop_s1),
                ("S2", _run_prop_s2),
                ("S3", _run_prop_s3),
                ("S4", _run_prop_s4),
            ):
                res, elapsed, peak_mb = _measure_with_rss(fn)
                rows_loaded = int(res["rows_loaded"])
                records.append(
                    {
                        "scenario": sc_name,
                        "approach": "proposed_duckdb_parquet",
                        "repeat": rep,
                        "files_loaded": int(res["files_loaded"]),
                        "rows_loaded": rows_loaded,
                        "elapsed_sec": round(elapsed, 6),
                        "throughput_rows_per_sec": round(rows_loaded / elapsed, 2) if elapsed > 0 else 0.0,
                        "peak_rss_mb": round(peak_mb, 2),
                        "storage_mb": round(float(res["storage_bytes"]) / (1024.0 * 1024.0), 4),
                    }
                )

            # ------------------------------------------------------------------
            # Nhánh 2: Phương án cơ sở (Pandas + CSV + Full Reload)
            # ------------------------------------------------------------------
            base_s1_cfg = _make_isolated_config(cfg, rep_root / "base_s1")
            base_s2_cfg = _make_isolated_config(cfg, rep_root / "base_s2")

            def _run_base_s1() -> dict[str, int | float]:
                return run_pandas_full_baseline(base_s1_cfg, from_ym="2025-09", to_ym="2025-09", symbols=symbols)

            def _run_base_s2() -> dict[str, int | float]:
                files_total = 0
                rows_total = 0
                last_storage = 0
                for to_ym in ("2025-09", "2025-10", "2025-11"):
                    res = run_pandas_full_baseline(base_s2_cfg, from_ym="2025-09", to_ym=to_ym, symbols=symbols)
                    files_total += int(res["files_loaded"])
                    rows_total += int(res["rows_loaded"])
                    last_storage = int(res["storage_bytes"])
                return {"files_loaded": files_total, "rows_loaded": rows_total, "storage_bytes": last_storage}

            def _run_base_s3() -> dict[str, int | float]:
                return run_pandas_full_baseline(base_s2_cfg, from_ym="2025-09", to_ym="2025-11", symbols=symbols)

            def _run_base_s4() -> dict[str, int | float]:
                with _temporary_bybit_delta(bybit_oct_file):
                    return run_pandas_full_baseline(base_s2_cfg, from_ym="2025-09", to_ym="2025-11", symbols=symbols)

            for sc_name, fn in (
                ("S1", _run_base_s1),
                ("S2", _run_base_s2),
                ("S3", _run_base_s3),
                ("S4", _run_base_s4),
            ):
                res, elapsed, peak_mb = _measure_with_rss(fn)
                rows_loaded = int(res["rows_loaded"])
                records.append(
                    {
                        "scenario": sc_name,
                        "approach": "baseline_pandas_csv",
                        "repeat": rep,
                        "files_loaded": int(res["files_loaded"]),
                        "rows_loaded": rows_loaded,
                        "elapsed_sec": round(elapsed, 6),
                        "throughput_rows_per_sec": round(rows_loaded / elapsed, 2) if elapsed > 0 else 0.0,
                        "peak_rss_mb": round(peak_mb, 2),
                        "storage_mb": round(float(res["storage_bytes"]) / (1024.0 * 1024.0), 4),
                    }
                )

            # Đo tỷ lệ nén CSV vs Parquet Snappy vs Parquet ZSTD trên tập Staging S2 của lượt 1
            if rep == 1:
                comp_df = _measure_compression_codecs(
                    prop_s2_cfg.staging_dir,
                    base_s2_cfg.staging_dir.parent / "staging_csv",
                )

    df = pd.DataFrame(
        records,
        columns=[
            "scenario",
            "approach",
            "repeat",
            "files_loaded",
            "rows_loaded",
            "elapsed_sec",
            "throughput_rows_per_sec",
            "peak_rss_mb",
            "storage_mb",
        ],
    )

    out_csv.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out_csv, index=False)

    if comp_df is not None:
        comp_out.parent.mkdir(parents=True, exist_ok=True)
        comp_df.to_csv(comp_out, index=False)

    _render_comparison_chart(df, out_chart)
    return df
