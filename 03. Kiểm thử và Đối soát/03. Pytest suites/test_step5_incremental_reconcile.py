import subprocess
import sys
from pathlib import Path

import duckdb
import yaml

from src.config import PipelineConfig
from src.manifest import ManifestStore
from src.pipeline import run_pipeline
from src.reconcile import run_reconciliation

# Đường dẫn gốc `02. Pipeline ETL/` phục vụ kiểm thử CLI `main.py`
PIPELINE_ROOT = Path(__file__).resolve().parents[2] / "02. Pipeline ETL"


def test_incremental_progression_rerun_and_single_day_overwrite(sample_config, make_binance_zip, make_bybit_gz):
    """Kiểm tra nạp tăng dần, chạy lại lũy đẳng (bỏ qua 100%) và ghi đè riêng 1 ngày Bybit không mất ngày khác."""
    raw_bz = sample_config.raw_dir / "binance"
    raw_by = sample_config.raw_dir / "bybit"
    raw_bz.mkdir(parents=True, exist_ok=True)
    raw_by.mkdir(parents=True, exist_ok=True)

    make_binance_zip(
        raw_bz / "BTCUSDT-aggTrades-2025-09.zip",
        [(1, 110000.0, 1.0, 1, 1, 1756684800100, False)],
    )
    make_bybit_gz(
        raw_by / "BTCUSDT2025-09-01.csv.gz",
        [(1756684801.0, "BTCUSDT", "Buy", 1.0, 110010.0, "PlusTick", "b9-1", 1.0, 1.0, 110010.0, 0)],
    )
    make_bybit_gz(
        raw_by / "BTCUSDT2025-09-02.csv.gz",
        [(1756771201.0, "BTCUSDT", "Sell", 2.0, 110020.0, "MinusTick", "b9-2", 1.0, 2.0, 220040.0, 0)],
    )

    # Lần 1: nạp tháng 09
    s1 = run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-09", symbols=("BTCUSDT",))
    assert s1.ok and sum(o.action == "loaded" for o in s1.outcomes) == 3

    # Lần 2: chạy lại không đổi -> bỏ qua 100%
    s2 = run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-09", symbols=("BTCUSDT",))
    assert s2.ok and all(o.action == "skipped" for o in s2.outcomes)

    # Lần 3 (Review Focus 4): cập nhật riêng ngày 2025-09-02 của Bybit -> ngày 2025-09-01 phải còn nguyên!
    make_bybit_gz(
        raw_by / "BTCUSDT2025-09-02.csv.gz",
        [(1756771201.0, "BTCUSDT", "Sell", 5.0, 110020.0, "MinusTick", "b9-2-new", 1.0, 5.0, 550100.0, 0)],
    )
    s3 = run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-09", symbols=("BTCUSDT",))
    assert s3.ok
    assert [o.action for o in s3.outcomes].count("loaded") == 1

    staging_glob = (
        sample_config.staging_dir / "venue=bybit/symbol=BTCUSDT/year_month=2025-09/*.parquet"
    ).as_posix()
    total_bybit_rows = duckdb.sql(f"SELECT COUNT(*) FROM read_parquet('{staging_glob}')").fetchall()[0][0]
    assert total_bybit_rows == 2
    assert all(c.passed for c in s3.reconciliations)


def test_full_mode_wipes_selected_partitions_only_and_reloads(sample_config, make_binance_zip, make_bybit_gz):
    """Kiểm tra chế độ `mode='full'` chỉ xóa phân vùng thuộc `[from_ym, to_ym]` của symbol được chọn và nạp lại."""
    raw_bz = sample_config.raw_dir / "binance"
    raw_by = sample_config.raw_dir / "bybit"

    # Tạo dữ liệu cho 2 tháng (2025-09 và 2025-10) và 2 symbol
    make_binance_zip(
        raw_bz / "BTCUSDT-aggTrades-2025-09.zip",
        [(1, 110000.0, 1.0, 1, 1, 1756684800100, False)],
    )
    make_binance_zip(
        raw_bz / "BTCUSDT-aggTrades-2025-10.zip",
        [(2, 112000.0, 1.0, 2, 2, 1759276800100, True)],
    )
    make_bybit_gz(
        raw_by / "SOLUSDT2025-09-01.csv.gz",
        [(1756684801.0, "SOLUSDT", "Buy", 10.0, 200.0, "PlusTick", "s9-1", 1.0, 10.0, 2000.0, 0)],
    )

    # Nạp lần đầu toàn bộ
    s_init = run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-10", symbols=("BTCUSDT", "SOLUSDT"))
    assert s_init.ok

    # Tạo một tệp Parquet mồ côi trong phân vùng 2025-09 của BTCUSDT để kiểm chứng bị xóa khi chạy full
    orphan_pq = (
        sample_config.staging_dir
        / "venue=binance/symbol=BTCUSDT/year_month=2025-09/part_orphan.parquet"
    )
    orphan_pq.write_bytes(b"orphan")

    # Chạy mode="full" chỉ cho BTCUSDT tháng 2025-09 -> nạp lại BTCUSDT 2025-09, xóa orphan, giữ nguyên 2025-10 & SOLUSDT
    s_full = run_pipeline(
        sample_config,
        from_ym="2025-09",
        to_ym="2025-09",
        mode="full",
        symbols=("BTCUSDT",),
    )
    assert s_full.ok
    assert not orphan_pq.exists()
    assert len(s_full.outcomes) == 1
    assert s_full.outcomes[0].action == "loaded"
    assert (
        sample_config.staging_dir / "venue=binance/symbol=BTCUSDT/year_month=2025-10/part_2025-10.parquet"
    ).is_file()
    assert (
        sample_config.staging_dir / "venue=bybit/symbol=SOLUSDT/year_month=2025-09/part_2025-09-01.parquet"
    ).is_file()


def test_reconciliation_handles_empty_and_detects_all_5_rule_violations(
    sample_config, make_binance_zip, make_bybit_gz
):
    """Kiểm tra `run_reconciliation` an toàn khi dữ liệu rỗng và bắt chính xác vi phạm của cả 5 quy tắc."""
    with ManifestStore(sample_config.db_path) as store:
        store.init_tables()
        empty_checks = run_reconciliation(sample_config, store)
    assert len(empty_checks) == 5
    assert all(c.passed for c in empty_checks)

    # Nạp 1 tập hợp lệ làm nền
    make_binance_zip(
        sample_config.raw_dir / "binance/BTCUSDT-aggTrades-2025-09.zip",
        [(10, 100.0, 2.0, 10, 10, 1756684800100, False)],
    )
    make_bybit_gz(
        sample_config.raw_dir / "bybit/BTCUSDT2025-09-01.csv.gz",
        [(1756684801.0, "BTCUSDT", "Buy", 3.0, 102.0, "PlusTick", "by-10", 1.0, 3.0, 306.0, 0)],
    )
    summary = run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-09", symbols=("BTCUSDT",))
    assert summary.ok

    # Phá dữ liệu Staging để kích hoạt TC-SIT-002 (trùng trade_id) và TC-REC-001 (lệch manifest)
    bz_pq = sample_config.staging_dir / "venue=binance/symbol=BTCUSDT/year_month=2025-09/part_2025-09.parquet"
    dup_pq = sample_config.staging_dir / "venue=binance/symbol=BTCUSDT/year_month=2025-09/part_dup.parquet"
    duckdb.sql(
        f"COPY (SELECT * FROM read_parquet('{bz_pq.as_posix()}')) "
        f"TO '{dup_pq.as_posix()}' (FORMAT PARQUET)"
    )

    # Phá dữ liệu Mart để kích hoạt TC-REC-002, TC-REC-003 (vwap > high_price) và TC-REC-004 (tfi_1m > 1.000001)
    mart_1m = sample_config.mart_dir / "mart_market_1m.parquet"
    tampered_mart = sample_config.mart_dir / "mart_market_1m.tampered.parquet"
    duckdb.sql(
        f"""
        COPY (
            SELECT * REPLACE (
                (high_price + 50.0) AS vwap,
                (total_quote_vol + 999.0) AS total_quote_vol,
                1.5::DOUBLE AS tfi_1m
            )
            FROM read_parquet('{mart_1m.as_posix()}')
        ) TO '{tampered_mart.as_posix()}' (FORMAT PARQUET)
        """
    )
    tampered_mart.replace(mart_1m)

    with ManifestStore(sample_config.db_path) as store:
        failed_checks = {c.check_id: c for c in run_reconciliation(sample_config, store)}

    assert not failed_checks["TC-SIT-002"].passed and failed_checks["TC-SIT-002"].violations >= 1
    assert not failed_checks["TC-REC-001"].passed and failed_checks["TC-REC-001"].violations >= 1
    assert not failed_checks["TC-REC-002"].passed and failed_checks["TC-REC-002"].violations >= 1
    assert not failed_checks["TC-REC-003"].passed and failed_checks["TC-REC-003"].violations >= 1
    assert not failed_checks["TC-REC-004"].passed and failed_checks["TC-REC-004"].violations >= 1


def test_cli_main_probe_run_and_reconcile_smoke(tmp_path: Path, make_binance_zip):
    """Kiểm thử khói (smoke test) giao diện CLI `main.py` với 3 lệnh: `probe`, `run`, `reconcile`."""
    raw_dir = tmp_path / "raw"
    staging_dir = tmp_path / "staging"
    mart_dir = tmp_path / "mart"
    quarantine_dir = tmp_path / "quarantine"
    db_path = tmp_path / "metadata.duckdb"
    cfg_path = tmp_path / "pipeline_config.yaml"
    probe_out = tmp_path / "probe_report.md"

    make_binance_zip(
        raw_dir / "binance/BTCUSDT-aggTrades-2025-09.zip",
        [(1, 100000.0, 0.5, 1, 1, 1756684800100, False)],
    )

    cfg_dict = {
        "paths": {
            "raw_dir": raw_dir.as_posix(),
            "staging_dir": staging_dir.as_posix(),
            "mart_dir": mart_dir.as_posix(),
            "quarantine_dir": quarantine_dir.as_posix(),
            "db_path": db_path.as_posix(),
        },
        "scope": {
            "symbols": ["BTCUSDT"],
            "venues": ["binance"],
            "market_type": "perp_usdt",
            "months": ["2025-09"],
        },
        "thresholds": {"taker_fee_bps": 10.5, "dislocation_bps": 20.0},
        "sources": {
            "binance_monthly_url": "https://example.com/{symbol}/{ym}.zip",
            "binance_daily_url": "https://example.com/{symbol}/{ymd}.zip",
            "bybit_daily_url": "https://example.com/{symbol}/{ymd}.csv.gz",
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg_dict, sort_keys=False), encoding="utf-8")

    # 1. Lệnh `probe`
    res_probe = subprocess.run(
        [sys.executable, "main.py", "probe", "--dir", str(raw_dir), "--out", str(probe_out)],
        cwd=PIPELINE_ROOT,
        capture_output=True,
        text=True,
    )
    assert res_probe.returncode == 0, res_probe.stderr
    assert probe_out.is_file()

    # 2. Lệnh `run`
    res_run = subprocess.run(
        [
            sys.executable,
            "main.py",
            "--config",
            str(cfg_path),
            "run",
            "--from",
            "2025-09",
            "--to",
            "2025-09",
            "--mode",
            "incremental",
        ],
        cwd=PIPELINE_ROOT,
        capture_output=True,
        text=True,
    )
    assert res_run.returncode == 0, res_run.stderr

    # 3. Lệnh `reconcile`
    res_rec = subprocess.run(
        [sys.executable, "main.py", "--config", str(cfg_path), "reconcile"],
        cwd=PIPELINE_ROOT,
        capture_output=True,
        text=True,
    )
    assert res_rec.returncode == 0, res_rec.stderr
