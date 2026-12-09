"""Tập lệnh tự động chạy toàn bộ bộ kiểm thử pytest và xuất báo cáo Markdown.

Cách dùng (từ thư mục gốc dự án):
    python scripts/generate_test_report.py

Đầu ra:
    - `05. Benchmark và Báo cáo/pytest_report.xml`: Báo cáo chuẩn JUnit XML do pytest sinh ra.
    - `05. Benchmark và Báo cáo/test_report.md`: Bảng tổng hợp kết quả kiểm thử tiếng Việt/Markdown.
"""

from datetime import datetime, timezone
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET


def _classify_testcase_status(tc: ET.Element) -> str:
    """Xác định trạng thái của một `<testcase>` trong JUnit XML (`PASSED`, `FAILED`, `ERROR`, `SKIPPED`).

    Tại sao: Định dạng JUnit XML biểu diễn lỗi/bỏ qua bằng thẻ con (`<failure>`, `<error>`, `<skipped>`)
    thay vì thuộc tính `status`, nên cần kiểm tra sự hiện diện của các thẻ con này.
    """
    if tc.find("failure") is not None:
        return "FAILED"
    if tc.find("error") is not None:
        return "ERROR"
    if tc.find("skipped") is not None:
        return "SKIPPED"
    return "PASSED"


def _escape_md(text: str) -> str:
    """Thoát ký tự `|` để không làm vỡ cấu trúc bảng Markdown."""
    return text.replace("|", "\\|").strip()


def generate_report(project_root: Path) -> int:
    """Chạy pytest với cờ `--junitxml` và chuyển đổi kết quả XML sang `test_report.md`.

    Trả về mã thoát (exit code) của tiến trình pytest để CI/script gọi có thể phát hiện lỗi ngay.
    """
    pipeline_root = project_root / "02. Pipeline ETL"
    report_dir = project_root / "05. Benchmark và Báo cáo"
    report_dir.mkdir(parents=True, exist_ok=True)

    xml_path = report_dir / "pytest_report.xml"
    md_path = report_dir / "test_report.md"

    # Chạy pytest bằng đúng trình thông dịch Python hiện tại với cwd là `02. Pipeline ETL`
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        f"--junitxml={xml_path}",
        "-v",
    ]
    proc = subprocess.run(cmd, cwd=pipeline_root, check=False)

    if not xml_path.exists():
        raise FileNotFoundError(f"Không tìm thấy tệp JUnit XML sau khi chạy pytest: {xml_path}")

    tree = ET.parse(xml_path)
    root = tree.getroot()

    rows: list[tuple[str, str, str, float]] = []
    passed = 0
    failed = 0
    errors = 0
    skipped = 0
    total_time = 0.0

    # JUnit XML của pytest có thể bọc <testsuite> trong <testsuites> hoặc dùng trực tiếp <testsuite>
    suites = root.findall(".//testsuite") if root.tag == "testsuites" else [root]
    for suite in suites:
        for tc in suite.findall("testcase"):
            classname = tc.attrib.get("classname", "unknown")
            # Lấy tên module test ngắn gọn (bỏ phần gói nếu có) làm cột Test Suite
            suite_name = classname.split(".")[-1] if classname else "unknown"
            test_name = tc.attrib.get("name", "unknown")
            elapsed = float(tc.attrib.get("time", "0.0"))
            status = _classify_testcase_status(tc)

            if status == "PASSED":
                passed += 1
            elif status == "FAILED":
                failed += 1
            elif status == "ERROR":
                errors += 1
            elif status == "SKIPPED":
                skipped += 1

            total_time += elapsed
            rows.append((suite_name, test_name, status, elapsed))

    total_tests = len(rows)
    ts_utc = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")

    lines = [
        "# Báo cáo Kiểm thử Tự động (Pytest Suite)",
        "",
        f"- **Thời điểm chạy (UTC):** {ts_utc}",
        f"- **Tổng số test:** {total_tests} | **Passed:** {passed} | **Failed:** {failed} | **Errors:** {errors} | **Skipped:** {skipped} | **Tổng thời gian:** {total_time:.3f}s",
        "",
        "| Test Suite | Test Name | Status | Time (s) |",
        "|---|---|---|---:|",
    ]

    for suite_name, test_name, status, elapsed in rows:
        lines.append(
            f"| {_escape_md(suite_name)} | {_escape_md(test_name)} | {status} | {elapsed:.4f} |"
        )

    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"Đã xuất báo cáo kiểm thử: {md_path} ({passed}/{total_tests} passed, {failed} failed)")
    return proc.returncode


if __name__ == "__main__":
    root_dir = Path(__file__).resolve().parents[1]
    raise SystemExit(generate_report(root_dir))
