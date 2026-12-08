from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import threading
import time
from typing import Callable

import psutil


@dataclass(frozen=True)
class PerfMetrics:
    """Kết quả đo lường hiệu năng và mức tiêu thụ RAM cho một kịch bản kiểm định.

    Thuộc tính:
        task_id: Mã định danh Task trong kế hoạch triển khai (ví dụ 'Perf-T2').
        scenario: Tên kịch bản kiểm thử tải (ví dụ 'sha256_streaming_50mb').
        units_processed: Tổng số đơn vị đã xử lý (dòng, MB, lượt tra cứu...).
        unit_name: Tên đơn vị đo của `units_processed` (mặc định 'rows').
        elapsed_sec: Tổng thời gian thực thi (giây) đo bằng đồng hồ đơn điệu `perf_counter`.
        throughput_per_sec: Thông lượng trung bình (`units_processed / elapsed_sec`).
        peak_rss_delta_mb: Độ tăng đỉnh bộ nhớ RSS (MB) so với trước khi chạy hàm mục tiêu.
        output_summary: Chuỗi tóm tắt thống kê đầu ra thực tế để đối chiếu trong báo cáo.
        passed_gate: Cờ cho biết kịch bản có thỏa mãn toàn bộ ngưỡng chấp nhận hay không.
    """

    task_id: str
    scenario: str
    units_processed: int
    unit_name: str
    elapsed_sec: float
    throughput_per_sec: float
    peak_rss_delta_mb: float
    output_summary: str
    passed_gate: bool


def _escape_md_cell(text: str) -> str:
    """Thoát ký tự phân tách cột Markdown (`|`) và xuống dòng để không làm vỡ bảng log."""
    return text.replace("|", "\\|").replace("\r", " ").replace("\n", " ").strip()


def _append_perf_log(log_md: Path, metrics: PerfMetrics) -> None:
    """Nối một dòng kết quả kiểm định vào sổ nhật ký Markdown `per_task_perf_log.md`.

    Nếu tệp chưa tồn tại hoặc rỗng, hàm tự động khởi tạo tiêu đề và phần đầu bảng
    trước khi ghi dòng dữ liệu nhằm đảm bảo tính lũy tiến qua nhiều Task.
    """
    log_path = Path(log_md)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    needs_header = not log_path.exists() or log_path.stat().st_size == 0
    ts_utc = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    gate_label = "PASS" if metrics.passed_gate else "FAIL"

    row_line = (
        f"| {_escape_md_cell(metrics.task_id)} "
        f"| {_escape_md_cell(metrics.scenario)} "
        f"| {metrics.units_processed:,} {metrics.unit_name} "
        f"| {metrics.elapsed_sec:.4f} "
        f"| {metrics.throughput_per_sec:,.2f} {metrics.unit_name}/s "
        f"| {metrics.peak_rss_delta_mb:.2f} "
        f"| {_escape_md_cell(metrics.output_summary)} "
        f"| {gate_label} "
        f"| {ts_utc} |\n"
    )

    with log_path.open("a", encoding="utf-8", newline="\n") as fh:
        if needs_header:
            fh.write("# Nhật ký Kiểm định Hiệu năng & Thống kê Thực tế theo Từng Task\n\n")
            fh.write(
                "| Task | Kịch bản | Khối lượng | Thời gian (s) | Thông lượng | "
                "Peak RSS Delta (MB) | Kết quả đầu ra | Đạt ngưỡng | Thời điểm (UTC) |\n"
            )
            fh.write("|---|---|---:|---:|---:|---:|---|---|---|\n")
        fh.write(row_line)


def measure_perf(
    task_id: str,
    scenario: str,
    fn: Callable[[], tuple[int, str]],
    *,
    unit_name: str = "rows",
    min_throughput: float = 0.0,
    max_elapsed_sec: float | None = None,
    max_rss_delta_mb: float | None = None,
    log_md: Path | None = None,
) -> PerfMetrics:
    """Đo thời gian thực thi, thông lượng và đỉnh RSS tăng thêm khi chạy `fn()`.

    Tại sao dùng background thread lấy mẫu mỗi 25 ms: nếu chỉ đo RSS trước và sau khi hàm
    kết thúc, các đợt cấp phát bộ nhớ tạm thời ở giữa hàm (peak spike) có thể bị bỏ sót sau
    khi Python thu gom rác. Việc lấy mẫu chu kỳ 25 ms giúp phát hiện chính xác rò rỉ hoặc
    cấp phát quá ngưỡng trong quá trình xử lý streaming.
    """
    process = psutil.Process()
    baseline_rss = process.memory_info().rss
    peak_rss = baseline_rss
    stop_event = threading.Event()
    rss_lock = threading.Lock()

    def _sample_rss() -> None:
        nonlocal peak_rss
        # Lặp lấy mẫu RSS mỗi 25 ms cho đến khi tác vụ chính phát tín hiệu dừng
        while not stop_event.wait(0.025):
            current_rss = process.memory_info().rss
            with rss_lock:
                if current_rss > peak_rss:
                    peak_rss = current_rss

    sampler = threading.Thread(target=_sample_rss, daemon=True)
    sampler.start()

    start_time = time.perf_counter()
    try:
        units_processed, output_summary = fn()
    finally:
        elapsed_sec = time.perf_counter() - start_time
        # Đo thêm một lần cuối trước khi dừng luồng để không bỏ lỡ tác vụ chạy nhanh hơn 25 ms
        final_rss = process.memory_info().rss
        with rss_lock:
            if final_rss > peak_rss:
                peak_rss = final_rss
        stop_event.set()
        sampler.join(timeout=1.0)

    throughput_per_sec = units_processed / elapsed_sec if elapsed_sec > 0 else 0.0
    peak_rss_delta_mb = max(0.0, (peak_rss - baseline_rss) / (1024 * 1024))

    # Kiểm tra toàn bộ cổng ngưỡng chấp nhận (throughput tối thiểu, thời gian và RAM tối đa)
    passed_gate = throughput_per_sec >= min_throughput
    if max_elapsed_sec is not None and elapsed_sec > max_elapsed_sec:
        passed_gate = False
    if max_rss_delta_mb is not None and peak_rss_delta_mb > max_rss_delta_mb:
        passed_gate = False

    metrics = PerfMetrics(
        task_id=task_id,
        scenario=scenario,
        units_processed=units_processed,
        unit_name=unit_name,
        elapsed_sec=elapsed_sec,
        throughput_per_sec=throughput_per_sec,
        peak_rss_delta_mb=peak_rss_delta_mb,
        output_summary=output_summary,
        passed_gate=passed_gate,
    )

    if log_md is not None:
        _append_perf_log(log_md, metrics)

    return metrics
