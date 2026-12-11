from pathlib import Path
import hashlib
import time

import duckdb

from src.manifest import ManifestStore, compute_sha256, verify_checksum_file
from src.perf_gate import PerfMetrics, measure_perf


def test_checksum_verification(tmp_path: Path, make_binance_zip):
    """Kiểm tra hàm băm SHA-256 streaming và đối chiếu file .CHECKSUM chuẩn của Binance."""
    z = make_binance_zip(
        tmp_path / "BTCUSDT-aggTrades-2025-09.zip",
        [(1, 100.0, 1.0, 1, 1, 1756684800000, False)],
        write_checksum=True,
    )
    chk = tmp_path / "BTCUSDT-aggTrades-2025-09.zip.CHECKSUM"

    # File .CHECKSUM vừa sinh phải khớp tuyệt đối với mã băm SHA-256 của file nén
    assert verify_checksum_file(z, chk) is True

    # Khi nội dung .CHECKSUM bị sửa sai (mô phỏng file tải lỗi/bị hỏng), hàm phải trả về False
    chk.write_text("0" * 64 + "  BTCUSDT-aggTrades-2025-09.zip\n", encoding="utf-8")
    assert verify_checksum_file(z, chk) is False


def test_compute_sha256_crosses_chunk_boundary(tmp_path: Path):
    """Kiểm tra compute_sha256 đọc đúng theo từng khối 1 MB trên file lớn hơn 1 MB."""
    # Tạo dữ liệu > 2.5 MB để đảm bảo vòng lặp đọc chunk 1 MB chạy qua nhiều lần đọc
    payload = b"DA-DE01-STREAM-HASH-" * 140_000
    target = tmp_path / "multi_chunk.bin"
    target.write_bytes(payload)

    expected = hashlib.sha256(payload).hexdigest()
    assert compute_sha256(target) == expected


def test_manifest_skip_and_retry_rules(tmp_path: Path):
    """Kiểm tra quy tắc lũy đẳng should_skip: chỉ bỏ qua khi status='loaded' và trùng file_hash."""
    db_path = tmp_path / "meta.duckdb"
    store = ManifestStore(db_path)
    store.init_tables()

    # Bản ghi đã nạp thành công ('loaded'): trùng hash -> bỏ qua; khác hash (file nguồn đổi) -> nạp lại
    store.record_status(
        file_name="f.zip",
        venue="binance",
        symbol="BTCUSDT",
        period="2025-09",
        file_hash="abc",
        status="loaded",
        row_count=10,
    )
    assert store.should_skip("binance", "BTCUSDT", "2025-09", "abc") is True
    assert store.should_skip("binance", "BTCUSDT", "2025-09", "xyz") is False

    # Bản ghi thất bại ('failed') hoặc đang chạy ('running'): không bao giờ bỏ qua để cho phép chạy bù
    store.record_status(
        file_name="f2.gz",
        venue="bybit",
        symbol="BTCUSDT",
        period="2025-10-10",
        file_hash="def",
        status="failed",
        error_msg="corrupt",
    )
    assert store.should_skip("bybit", "BTCUSDT", "2025-10-10", "def") is False

    # Ghi đè trạng thái từ 'failed' sang 'loaded' bằng khóa chính (venue, symbol, period)
    store.record_status(
        file_name="f2.gz",
        venue="bybit",
        symbol="BTCUSDT",
        period="2025-10-10",
        file_hash="def",
        status="loaded",
        row_count=25,
    )
    assert store.should_skip("bybit", "BTCUSDT", "2025-10-10", "def") is True


def test_bybit_october_completeness_detects_missing_days(tmp_path: Path):
    """Kiểm tra đối chiếu độ đầy đủ theo ngày của Bybit trong tháng 10 (31 ngày)."""
    store = ManifestStore(tmp_path / "meta.duckdb")
    store.init_tables()

    # Nạp 30 ngày đầu của tháng 2025-10, cố tình thiếu ngày 2025-10-31
    for d in range(1, 31):
        store.record_status(
            file_name=f"BTCUSDT2025-10-{d:02d}.csv.gz",
            venue="bybit",
            symbol="BTCUSDT",
            period=f"2025-10-{d:02d}",
            file_hash=f"h{d}",
            status="loaded",
            row_count=5,
        )

    rep = store.check_completeness("bybit", "BTCUSDT", "2025-10")
    assert rep.expected_files == 31
    assert rep.loaded_files == 30
    assert rep.missing_periods == ["2025-10-31"]
    assert rep.is_complete is False
    assert abs(rep.ratio - (30 / 31)) < 1e-9


def test_binance_monthly_completeness_and_run_log(tmp_path: Path):
    """Kiểm tra độ đầy đủ theo tháng của Binance (expected=1), ghi run_log và đóng khóa file trên Windows."""
    db_path = tmp_path / "meta_ctx.duckdb"
    with ManifestStore(db_path) as store:
        store.init_tables()

        # Trước khi nạp: Binance tháng 2025-09 phải báo thiếu đúng kỳ '2025-09'
        rep_before = store.check_completeness("binance", "SOLUSDT", "2025-09")
        assert rep_before.expected_files == 1
        assert rep_before.loaded_files == 0
        assert rep_before.missing_periods == ["2025-09"]
        assert rep_before.is_complete is False

        # Sau khi nạp xong: độ đầy đủ đạt 100%
        store.record_status(
            file_name="SOLUSDT-aggTrades-2025-09.zip",
            venue="binance",
            symbol="SOLUSDT",
            period="2025-09",
            file_hash="hash_sol",
            status="loaded",
            row_count=1234,
        )
        rep_after = store.check_completeness("binance", "SOLUSDT", "2025-09")
        assert rep_after.expected_files == 1
        assert rep_after.loaded_files == 1
        assert rep_after.missing_periods == []
        assert rep_after.is_complete is True
        assert rep_after.ratio == 1.0

        # Ghi nhận 1 lượt chạy vào bảng run_log
        store.log_run(
            run_id="run_test_001",
            mode="incremental",
            from_ym="2025-09",
            to_ym="2025-09",
            files_seen=1,
            files_loaded=1,
            files_skipped=0,
            files_failed=0,
            rows_loaded=1234,
            status="success",
            elapsed_sec=0.42,
        )

    # Kiểm tra trực tiếp dữ liệu trong run_log rồi xóa file tạm để xác nhận không bị khóa file trên Windows
    conn = duckdb.connect(str(db_path))
    try:
        row = conn.execute(
            "SELECT run_id, mode, rows_loaded, status, logged_at FROM run_log WHERE run_id = ?",
            ["run_test_001"],
        ).fetchone()
    finally:
        conn.close()

    assert row is not None
    assert row[0] == "run_test_001"
    assert row[1] == "incremental"
    assert row[2] == 1234
    assert row[3] == "success"
    assert row[4] is not None

    # Nếu ManifestStore không đóng kết nối sạch, lệnh unlink() trên Windows sẽ văng PermissionError
    db_path.unlink()
    assert not db_path.exists()


def test_measure_perf_records_metrics_and_evaluates_gates(tmp_path: Path):
    """Kiểm tra cổng hiệu năng perf_gate.measure_perf: đo thời gian, RSS, đánh giá ngưỡng và ghi bảng Markdown."""
    log_file = tmp_path / "perf_log.md"

    def _work_ok() -> tuple[int, str]:
        # Chờ ngắn > 30ms để luồng nền psutil kịp lấy mẫu ít nhất 1 chu kỳ 25ms
        time.sleep(0.04)
        return 1000, "ok_summary"

    m_pass = measure_perf(
        task_id="Perf-Test",
        scenario="ok_case",
        fn=_work_ok,
        unit_name="items",
        min_throughput=100.0,
        max_elapsed_sec=2.0,
        max_rss_delta_mb=100.0,
        log_md=log_file,
    )
    assert isinstance(m_pass, PerfMetrics)
    assert m_pass.passed_gate is True
    assert m_pass.units_processed == 1000
    assert m_pass.elapsed_sec > 0.0
    assert m_pass.throughput_per_sec > 100.0

    # Kịch bản vi phạm min_throughput phải trả về passed_gate=False và vẫn nối dòng vào file log
    m_fail = measure_perf(
        task_id="Perf-Test",
        scenario="fail_case",
        fn=_work_ok,
        unit_name="items",
        min_throughput=10_000_000.0,
        log_md=log_file,
    )
    assert m_fail.passed_gate is False

    content = log_file.read_text(encoding="utf-8")
    assert "| Task | Kịch bản |" in content
    assert "ok_case" in content and "PASS" in content
    assert "fail_case" in content and "FAIL" in content
