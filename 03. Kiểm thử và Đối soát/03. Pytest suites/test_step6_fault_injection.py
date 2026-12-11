from pathlib import Path

import duckdb
import pytest

from src.ingest import ingest_single_file
from src.manifest import ManifestStore
from src.pipeline import run_pipeline


def _sql_path(path: Path) -> str:
    """Chuẩn hóa đường dẫn sang POSIX và thoát dấu nháy đơn để an toàn trong SQL DuckDB."""
    return path.as_posix().replace("'", "''")


def test_ETL01_idempotent_rerun_zero_duplicates(sample_config, make_binance_zip):
    """ETL-01: Chạy lại pipeline trên cùng bộ tệp nguồn phải bỏ qua (skipped) và không sinh bản ghi trùng.

    Tại sao: Đảm bảo tính lũy đẳng (idempotency) ở tầng điều phối — khi re-run hoặc cron chạy lặp lại
    trên dữ liệu không đổi (cùng SHA-256), pipeline không nạp lại và không tạo dữ liệu trùng lặp
    trong Staging/Mart.
    """
    raw_bz = sample_config.raw_dir / "binance"
    raw_bz.mkdir(parents=True, exist_ok=True)
    make_binance_zip(
        raw_bz / "BTCUSDT-aggTrades-2025-10.zip",
        [(1, 120000.0, 1.0, 1, 1, 1760054400100, False)],
    )

    # Lượt chạy đầu tiên: nạp mới hoàn toàn
    s1 = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    assert s1.ok
    assert sum(1 for o in s1.outcomes if o.action == "loaded") == 1

    # Lượt chạy thứ hai trên cùng tệp nguồn: mọi tệp đều bị bỏ qua (skipped), không nạp trùng
    s2 = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    assert s2.ok
    assert sum(1 for o in s2.outcomes if o.action == "loaded") == 0
    assert sum(1 for o in s2.outcomes if o.action == "skipped") == 1

    pq = sample_config.staging_dir / "venue=binance/symbol=BTCUSDT/year_month=2025-10/part_2025-10.parquet"
    row_count = duckdb.sql(f"SELECT COUNT(*) FROM read_parquet('{_sql_path(pq)}')").fetchall()[0][0]
    assert row_count == 1


def test_ETL02_missing_bybit_daily_file_warns_completeness(sample_config, make_bybit_gz):
    """ETL-02: Thiếu tệp ngày của Bybit phải được ghi nhận rõ trong báo cáo độ đầy đủ (completeness).

    Tại sao: Bybit phát hành tệp theo từng ngày (`YYYY-MM-DD.csv.gz`); nếu thiếu một số ngày trong
    tháng (ví dụ chỉ có ngày 2025-10-10), hệ thống vẫn phải chạy thông suốt nhưng cờ `is_complete`
    phải là False và liệt kê chính xác các ngày thiếu trong `missing_periods`.
    """
    raw_by = sample_config.raw_dir / "bybit"
    raw_by.mkdir(parents=True, exist_ok=True)
    make_bybit_gz(
        raw_by / "BTCUSDT2025-10-10.csv.gz",
        [(1760054400.5, "BTCUSDT", "Buy", 1.0, 120000.0, "PlusTick", "u1", 1.0, 1.0, 120000.0, 0)],
    )

    summary = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    bybit_comp = [c for c in summary.completeness if c.venue == "bybit"][0]
    assert not bybit_comp.is_complete
    assert bybit_comp.loaded_files == 1
    assert "2025-10-11" in bybit_comp.missing_periods


def test_ETL03_schema_drift_renamed_column_preserves_existing_partition(sample_config, make_bybit_gz):
    """ETL-03: Biến đổi schema (đổi tên cột bắt buộc) phải fail-fast và bảo toàn phân vùng Staging cũ.

    Tại sao: Khi sàn giao dịch thay đổi tên cột (ví dụ `size` -> `qty`), pipeline phải phát hiện
    ngay ở bước kiểm tra header (SchemaValidationError), đánh dấu `failed` và tuyệt đối không
    ghi đè làm mất hoặc hỏng phân vùng Parquet hợp lệ đã nạp trước đó.
    """
    raw_by = sample_config.raw_dir / "bybit"
    raw_by.mkdir(parents=True, exist_ok=True)
    target = raw_by / "BTCUSDT2025-10-10.csv.gz"

    # Nạp bản dữ liệu hợp lệ ban đầu
    make_bybit_gz(
        target,
        [(1760054400.5, "BTCUSDT", "Buy", 1.5, 120000.0, "PlusTick", "u-good", 1.0, 1.5, 180000.0, 0)],
    )
    s1 = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    assert s1.ok

    # Ghi đè tệp nguồn với cột `size` bị đổi tên thành `qty` để giả lập Schema Drift
    make_bybit_gz(
        target,
        [(1760054400.5, "BTCUSDT", "Buy", 9.0, 120000.0, "PlusTick", "u-bad", 1.0, 9.0, 1080000.0, 0)],
        rename_col={"size": "qty"},
    )
    s2 = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    assert not s2.ok
    assert s2.outcomes[0].action == "failed"

    # Kiểm tra phân vùng cũ vẫn còn nguyên vẹn dữ liệu `u-good`
    pq = sample_config.staging_dir / "venue=bybit/symbol=BTCUSDT/year_month=2025-10/part_2025-10-10.parquet"
    trade_id = duckdb.sql(f"SELECT trade_id FROM read_parquet('{_sql_path(pq)}')").fetchall()[0][0]
    assert trade_id == "u-good"


def test_ETL04_corrupted_archive_isolated_from_healthy_files(sample_config, make_binance_zip, make_bybit_gz):
    """ETL-04: Tệp nén bị hỏng phải bị cô lập (`failed`) mà không làm gián đoạn các tệp khỏe mạnh khác.

    Tại sao: Trong một lượt chạy nhiều sàn/nhiều tệp, một tệp `.csv.gz` hoặc `.zip` bị cắt cụt
    khi tải về chỉ được phép đánh dấu `failed` cho riêng tệp đó; các tệp hợp lệ khác (như Binance)
    vẫn phải nạp thành công (`loaded`) vào Staging.
    """
    raw_bz = sample_config.raw_dir / "binance"
    raw_by = sample_config.raw_dir / "bybit"
    raw_bz.mkdir(parents=True, exist_ok=True)
    raw_by.mkdir(parents=True, exist_ok=True)

    make_binance_zip(
        raw_bz / "BTCUSDT-aggTrades-2025-10.zip",
        [(1, 120000.0, 1.0, 1, 1, 1760054400100, False)],
    )
    bad_gz = make_bybit_gz(
        raw_by / "BTCUSDT2025-10-10.csv.gz",
        [(1760054400.5, "BTCUSDT", "Buy", 1.0, 120000.0, "PlusTick", "u1", 1.0, 1.0, 120000.0, 0)],
    )
    # Cắt cụt tệp gzip xuống 12 byte để giả lập lỗi tệp nén hỏng giữa chừng
    bad_gz.write_bytes(bad_gz.read_bytes()[:12])

    summary = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    actions = {o.venue: o.action for o in summary.outcomes}
    assert actions == {"binance": "loaded", "bybit": "failed"}
    assert not summary.ok


def test_ETL05_microsecond_timestamp_quarantined_by_dq_rule(sample_config, make_binance_zip):
    """ETL-05: Dòng có timestamp đơn vị micro giây (16 chữ số) phải bị đẩy vào Quarantine với mã `TIMESTAMP_UNIT_ERROR`.

    Tại sao: Binance có thể chuyển đổi định dạng thời gian từ ms (13 chữ số) sang µs (16 chữ số);
    quy tắc Data Quality phải tách riêng dòng sai đơn vị vào vùng Quarantine để không làm sai lệch
    trục thời gian UTC của Staging, đồng thời vẫn giữ lại các dòng ms hợp lệ.
    """
    raw_bz = sample_config.raw_dir / "binance"
    raw_bz.mkdir(parents=True, exist_ok=True)
    zip_path = make_binance_zip(
        raw_bz / "BTCUSDT-aggTrades-2025-10.zip",
        [
            (1, 120000.0, 1.0, 1, 1, 1760054400100, False),       # ms hợp lệ (13 chữ số)
            (2, 120000.0, 1.0, 2, 2, 1760054400100000, False),    # µs sai đơn vị (16 chữ số)
        ],
    )

    with ManifestStore(sample_config.db_path) as store:
        store.init_tables()
        out = ingest_single_file(sample_config, store, zip_path)

    assert out.action == "loaded"
    assert out.valid_rows == 1
    assert out.quarantine_rows == 1

    q_pq = next((sample_config.quarantine_dir / "venue=binance/symbol=BTCUSDT").glob("*.parquet"))
    reason = duckdb.sql(f"SELECT quarantine_reason FROM read_parquet('{_sql_path(q_pq)}')").fetchall()[0][0]
    assert reason == "TIMESTAMP_UNIT_ERROR"


def test_ETL06_mid_write_failure_leaves_no_partial_partition(sample_config, make_binance_zip):
    """ETL-06: Lỗi xảy ra giữa chừng trước khi commit không được để lại tệp `.tmp*` hay phân vùng dở dang.

    Tại sao: Ghi phân vùng Staging tuân theo cơ chế nguyên tử (atomic write ra tệp tạm rồi `os.replace`);
    nếu tiến trình sập trước lúc commit (`fail_before_commit=True`), khối `finally` phải dọn sạch
    mọi tệp `.tmp*` và giữ nguyên vẹn tuyệt đối dữ liệu `part_*.parquet` đã tồn tại từ lượt trước.
    """
    raw_bz = sample_config.raw_dir / "binance"
    raw_bz.mkdir(parents=True, exist_ok=True)
    f1 = make_binance_zip(
        raw_bz / "BTCUSDT-aggTrades-2025-10.zip",
        [(1, 120000.0, 1.0, 1, 1, 1760054400100, False)],
    )

    with ManifestStore(sample_config.db_path) as store:
        store.init_tables()
        # Nạp bản sạch ban đầu thành công
        ingest_single_file(sample_config, store, f1)

        # Tạo bản mới khác dữ liệu và kích hoạt lỗi giả lập ngay trước bước os.replace
        f2 = make_binance_zip(
            raw_bz / "BTCUSDT-aggTrades-2025-10.zip",
            [(99, 99999.0, 9.0, 9, 9, 1760054400900, True)],
        )
        with pytest.raises(RuntimeError):
            ingest_single_file(sample_config, store, f2, force=True, fail_before_commit=True)

    part_dir = sample_config.staging_dir / "venue=binance/symbol=BTCUSDT/year_month=2025-10"
    assert list(part_dir.glob(".tmp*")) == []
    pq = part_dir / "part_2025-10.parquet"
    trade_id = duckdb.sql(f"SELECT trade_id FROM read_parquet('{_sql_path(pq)}')").fetchall()[0][0]
    assert trade_id == "1"
