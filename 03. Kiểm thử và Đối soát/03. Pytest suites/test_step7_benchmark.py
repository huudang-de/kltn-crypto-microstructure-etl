from pathlib import Path

from src.bench.runner import run_benchmark_suite


def test_benchmark_s1_to_s4_compares_proposed_vs_baseline(
    sample_config,
    make_binance_zip,
    make_bybit_gz,
    tmp_path: Path,
):
    """Kiểm thử tích hợp S1–S4 so sánh phương án đề xuất (DuckDB+Parquet) và cơ sở (Pandas+CSV)."""
    raw_bz = sample_config.raw_dir / "binance"
    raw_by = sample_config.raw_dir / "bybit"
    raw_bz.mkdir(parents=True, exist_ok=True)
    raw_by.mkdir(parents=True, exist_ok=True)

    # Sinh dữ liệu mô phỏng 3 tháng (2025-09, 2025-10, 2025-11) cho cả Binance và Bybit
    for ym, ts_ms, ts_s in [
        ("2025-09", 1756684800100, 1756684801.0),
        ("2025-10", 1760054400100, 1760054401.0),
        ("2025-11", 1761955200100, 1761955201.0),
    ]:
        make_binance_zip(
            raw_bz / f"BTCUSDT-aggTrades-{ym}.zip",
            [(i, 115000.0 + i, 0.5, i, i, ts_ms + i * 1000, i % 2 == 0) for i in range(1, 51)],
        )
        make_bybit_gz(
            raw_by / f"BTCUSDT{ym}-10.csv.gz",
            [
                (ts_s + i, "BTCUSDT", "Buy", 0.5, 115010.0 + i, "PlusTick", f"{ym}-{i}", 1.0, 0.5, 57505.0, 0)
                for i in range(1, 51)
            ],
        )

    csv_out = tmp_path / "bench.csv"
    chart_out = tmp_path / "bench.png"
    comp_out = tmp_path / "comp.csv"

    df = run_benchmark_suite(
        sample_config,
        repeats=1,
        symbols=("BTCUSDT",),
        out_csv=csv_out,
        out_chart=chart_out,
        compression_csv=comp_out,
    )

    # Kiểm tra S3: phương án đề xuất bỏ qua 100% file không đổi, cơ sở phải nạp lại toàn bộ
    s3_prop = df[(df.scenario == "S3") & (df.approach == "proposed_duckdb_parquet")].iloc[0]
    s3_base = df[(df.scenario == "S3") & (df.approach == "baseline_pandas_csv")].iloc[0]
    assert s3_prop["files_loaded"] == 0 and s3_base["files_loaded"] > 0
    assert s3_prop["storage_mb"] < s3_base["storage_mb"]

    # Kiểm tra S4: phương án đề xuất chỉ nạp lại đúng 1 file Bybit tháng 10 bị sửa
    s4_prop = df[(df.scenario == "S4") & (df.approach == "proposed_duckdb_parquet")].iloc[0]
    assert s4_prop["files_loaded"] == 1

    # Kiểm tra đủ 3 tệp báo cáo đầu ra được tạo thành công
    assert csv_out.exists() and chart_out.exists() and comp_out.exists()
