import gzip
from pathlib import Path

import duckdb
import pytest

from src.downloader import build_download_plan
from src.ingest import (
    CorruptedArchiveError,
    SchemaValidationError,
    ingest_single_file,
    parse_file_metadata,
)
from src.manifest import ManifestStore


def test_bybit_rounding_ms_and_extra_rpi_column(sample_config, make_bybit_gz, tmp_path: Path):
    """Kiểm chứng chuyển đổi mili giây Bybit không bị sai số IEEE-754 và bỏ qua cột thừa RPI."""
    # 1760054400.055 * 1000 trong float IEEE-754 dễ thành .0549999 -> phải ra đúng .055
    f = make_bybit_gz(
        tmp_path / "BTCUSDT2025-10-10.csv.gz",
        [
            (1760054400.055, "BTCUSDT", "Buy", 0.5, 120000.0, "PlusTick", "id-1", 1.0, 0.5, 60000.0, 0),
            (1760054401.000, "BTCUSDT", "Sell", -1.0, 120000.0, "MinusTick", "id-bad-qty", 1.0, -1.0, -120000.0, 0),
            (1760054400.055, "BTCUSDT", "Buy", 0.5, 120000.0, "PlusTick", "id-1", 1.0, 0.5, 60000.0, 0),
        ],
        extra_rpi_col=True,
    )
    store = ManifestStore(sample_config.db_path)
    store.init_tables()
    out = ingest_single_file(sample_config, store, f)
    assert out.action == "loaded"
    assert out.valid_rows == 1
    assert out.quarantine_rows == 2

    pq = sample_config.staging_dir / "venue=bybit/symbol=BTCUSDT/year_month=2025-10/part_2025-10-10.parquet"
    assert pq.exists()
    row = duckdb.sql(
        f"SELECT epoch_ms(trade_ts_utc), taker_side, quote_volume FROM read_parquet('{pq.as_posix()}')"
    ).fetchall()[0]
    assert row == (1760054400055, "BUY", 60000.0)


def test_binance_headerless_and_buyer_maker_mapping(sample_config, make_binance_zip, tmp_path: Path):
    """Kiểm chứng tự nhận diện file Binance không tiêu đề và ánh xạ is_buyer_maker -> taker_side."""
    f = make_binance_zip(
        tmp_path / "SOLUSDT-aggTrades-2025-09.zip",
        [
            (9001, 200.0, 10.0, 1, 1, 1756684800100, True),     # True -> SELL
            (9002, 200.0, 5.0, 2, 2, 1759276800000, False),     # 2025-10-01 -> OUT_OF_PERIOD cho 2025-09
        ],
        include_header=False,
    )
    store = ManifestStore(sample_config.db_path)
    store.init_tables()
    out = ingest_single_file(sample_config, store, f)
    assert out.action == "loaded"
    assert out.valid_rows == 1
    assert out.quarantine_rows == 1

    pq = sample_config.staging_dir / "venue=binance/symbol=SOLUSDT/year_month=2025-09/part_2025-09.parquet"
    assert pq.exists()
    side, qv = duckdb.sql(
        f"SELECT taker_side, quote_volume FROM read_parquet('{pq.as_posix()}')"
    ).fetchall()[0]
    assert side == "SELL"
    assert qv == 2000.0

    # Kiểm tra đúng 11 cột Canonical Schema
    cols = [
        desc[0]
        for desc in duckdb.sql(
            f"SELECT * FROM read_parquet('{pq.as_posix()}', hive_partitioning=false) LIMIT 0"
        ).description
    ]
    assert cols == [
        "venue",
        "market_type",
        "symbol",
        "trade_id",
        "trade_ts_utc",
        "trade_date",
        "price",
        "quantity",
        "quote_volume",
        "taker_side",
        "ingest_batch_id",
    ]


def test_all_five_dq_quarantine_reasons(sample_config, make_binance_zip, tmp_path: Path):
    """Kiểm chứng đầy đủ 5 quy tắc cách ly lỗi DQ trên dữ liệu Binance."""
    # Mốc hợp lệ trong 2025-10: 1760054400000 (2025-10-10T00:00:00Z)
    f = make_binance_zip(
        tmp_path / "BTCUSDT-aggTrades-2025-10.zip",
        [
            (1001, 100000.0, 0.5, 1, 1, 1760054400000, False),             # Hợp lệ
            ("", 100000.0, 0.5, 2, 2, 1760054401000, False),               # NULL_REQUIRED (thiếu agg_trade_id)
            (1003, -50.0, 0.5, 3, 3, 1760054402000, True),                 # INVALID_PRICE_QTY (giá âm)
            (1004, 100000.0, 0.5, 4, 4, 1760054403000000, False),          # TIMESTAMP_UNIT_ERROR (micro giây)
            (1005, 100000.0, 0.5, 5, 5, 1761955200000, False),             # OUT_OF_PERIOD (2025-11-01)
            (1001, 100000.0, 0.5, 1, 1, 1760054400000, False),             # DUPLICATE_TRADE_ID (trùng 1001)
        ],
        include_header=True,
    )
    store = ManifestStore(sample_config.db_path)
    store.init_tables()
    out = ingest_single_file(sample_config, store, f)
    assert out.action == "loaded"
    assert out.valid_rows == 1
    assert out.quarantine_rows == 5

    q_pq = sample_config.quarantine_dir / f"venue=binance/symbol=BTCUSDT/part_2025-10_{out.batch_id}.parquet"
    assert q_pq.exists()
    reasons = {
        row[0]: row[1]
        for row in duckdb.sql(
            f"SELECT quarantine_reason, COUNT(*) FROM read_parquet('{q_pq.as_posix()}') GROUP BY 1"
        ).fetchall()
    }
    assert reasons == {
        "NULL_REQUIRED": 1,
        "INVALID_PRICE_QTY": 1,
        "TIMESTAMP_UNIT_ERROR": 1,
        "OUT_OF_PERIOD": 1,
        "DUPLICATE_TRADE_ID": 1,
    }


def test_corrupted_archive_and_schema_validation_errors(sample_config, make_bybit_gz, tmp_path: Path):
    """Kiểm chứng bắt lỗi tệp nén hỏng (CorruptedArchiveError) và sai cấu trúc cột (SchemaValidationError)."""
    store = ManifestStore(sample_config.db_path)
    store.init_tables()

    # 1. Tệp .zip hỏng
    bad_zip = tmp_path / "BTCUSDT-aggTrades-2025-10.zip"
    bad_zip.write_bytes(b"not-a-valid-zip-content")
    out_zip = ingest_single_file(sample_config, store, bad_zip)
    assert out_zip.action == "failed"
    assert out_zip.error is not None

    # 2. Tệp .csv.gz hỏng
    bad_gz = tmp_path / "SOLUSDT2025-10-10.csv.gz"
    bad_gz.write_bytes(b"not-a-valid-gzip-stream")
    out_gz = ingest_single_file(sample_config, store, bad_gz)
    assert out_gz.action == "failed"
    assert out_gz.error is not None

    # 3. Tệp Bybit thiếu cột bắt buộc trdMatchID (Schema Drift)
    drift_gz = make_bybit_gz(
        tmp_path / "BTCUSDT2025-10-11.csv.gz",
        [(1760140800.0, "BTCUSDT", "Buy", 1.0, 120000.0, "PlusTick", "id-1", 1.0, 1.0, 120000.0, 0)],
        rename_col={"trdMatchID": "trade_match_id_renamed"},
    )
    out_drift = ingest_single_file(sample_config, store, drift_gz)
    assert out_drift.action == "failed"
    assert out_drift.error is not None

    # Kiểm tra kế thừa exception chuẩn
    assert issubclass(CorruptedArchiveError, ValueError)
    assert issubclass(SchemaValidationError, ValueError)


def test_atomic_fail_before_commit_cleans_temp_files(sample_config, make_binance_zip, tmp_path: Path):
    """Kiểm chứng tính nguyên tử (ETL-06): khi fail_before_commit=True, không để lại file tạm hay file đích."""
    f = make_binance_zip(
        tmp_path / "BTCUSDT-aggTrades-2025-10.zip",
        [(1001, 100000.0, 1.0, 1, 1, 1760054400000, False)],
        include_header=True,
    )
    store = ManifestStore(sample_config.db_path)
    store.init_tables()

    with pytest.raises(RuntimeError):
        ingest_single_file(sample_config, store, f, fail_before_commit=True)

    # Không có file parquet chính thức hay file .tmp_* nào tồn tại trong staging/quarantine
    assert list(sample_config.staging_dir.rglob("*.parquet")) == []
    assert list(sample_config.quarantine_dir.rglob("*.parquet")) == []


def test_incremental_skip_and_force_reingest(sample_config, make_binance_zip, tmp_path: Path):
    """Kiểm chứng cơ chế bỏ qua tệp đã nạp (incremental) và nạp lại khi bật force=True."""
    f = make_binance_zip(
        tmp_path / "BTCUSDT-aggTrades-2025-10.zip",
        [(1001, 100000.0, 1.0, 1, 1, 1760054400000, False)],
        include_header=True,
    )
    store = ManifestStore(sample_config.db_path)
    store.init_tables()

    first = ingest_single_file(sample_config, store, f)
    assert first.action == "loaded"

    second = ingest_single_file(sample_config, store, f)
    assert second.action == "skipped"

    forced = ingest_single_file(sample_config, store, f, force=True)
    assert forced.action == "loaded"


def test_build_download_plan_and_parse_file_metadata(sample_config):
    """Kiểm chứng lập kế hoạch tải đa sàn và phân tích metadata từ tên tệp chuẩn."""
    plan = build_download_plan(sample_config, ["BTCUSDT"], ["2025-10"])
    # Tháng 10 có 31 ngày Bybit + 1 file tháng Binance = 32 mục
    assert len(plan) == 32
    binance_items = [item for item in plan if item["venue"] == "binance"]
    bybit_items = [item for item in plan if item["venue"] == "bybit"]
    assert len(binance_items) == 1
    assert len(bybit_items) == 31
    assert binance_items[0]["period"] == "2025-10"
    assert binance_items[0]["checksum_url"].endswith(".zip.CHECKSUM")
    assert bybit_items[0]["period"] == "2025-10-01"
    assert bybit_items[-1]["period"] == "2025-10-31"

    assert parse_file_metadata(Path("BTCUSDT-aggTrades-2025-10.zip")) == (
        "binance",
        "BTCUSDT",
        "2025-10",
        "2025-10",
    )
    assert parse_file_metadata(Path("BTCUSDT-aggTrades-2025-10-10.zip")) == (
        "binance",
        "BTCUSDT",
        "2025-10-10",
        "2025-10",
    )
    assert parse_file_metadata(Path("SOLUSDT2025-09-15.csv.gz")) == (
        "bybit",
        "SOLUSDT",
        "2025-09-15",
        "2025-09",
    )
