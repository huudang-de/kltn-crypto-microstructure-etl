import csv
import gzip
import io
import zipfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator, Literal

# Thứ tự 7 cột chuẩn của Binance USDⓈ-M Futures aggTrades dùng khi gặp file lịch sử không có dòng tiêu đề
BINANCE_DEFAULT_COLUMNS = [
    "agg_trade_id",
    "price",
    "quantity",
    "first_trade_id",
    "last_trade_id",
    "transact_time",
    "is_buyer_maker",
]

# Tập cột bắt buộc phải có để chuẩn hóa Canonical Schema; cột thừa sẽ được bỏ qua linh hoạt
BINANCE_REQUIRED_COLUMNS = {
    "agg_trade_id",
    "price",
    "quantity",
    "transact_time",
    "is_buyer_maker",
}

BYBIT_REQUIRED_COLUMNS = {
    "timestamp",
    "symbol",
    "side",
    "size",
    "price",
    "trdMatchID",
}

# Mốc epoch chuẩn UTC dùng để quy đổi timestamp mà không bị lệch múi giờ máy cục bộ (ví dụ UTC+7)
_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class FileProfile:
    """Hồ sơ tóm tắt của một tệp dữ liệu nén thô (Binance .zip hoặc Bybit .csv.gz) ở Bước 1."""

    file_name: str
    venue: str
    compressed_bytes: int
    row_count: int
    columns: list[str]
    min_ts_utc: str
    max_ts_utc: str
    detected_ts_unit: str


def _detect_ts_unit(ts_val: float) -> str:
    """Tự động nhận diện đơn vị thời gian dựa vào độ lớn giá trị epoch.

    - < 1e11: giây dạng số thực (Bybit, ví dụ 1760054400.055)
    - 1e11 .. < 1e14: mili-giây (Binance Futures, ví dụ 1760054400023)
    - >= 1e14: micro-giây (phòng trường hợp nguồn chuyển sang độ phân giải µs)
    """
    if ts_val < 1e11:
        return "s_float"
    if ts_val < 1e14:
        return "ms"
    return "us"


def _ts_to_utc_iso(ts_val: float, unit: str) -> str:
    """Quy đổi giá trị timestamp số sang chuỗi thời gian chuẩn ISO-8601 UTC (hậu tố Z).

    Dùng `round(ts_val * 1000.0)` cho giây dạng float để tránh sai số làm tròn IEEE-754
    (ví dụ 1760054400.055 * 1000 nếu ép int trực tiếp dễ bị hụt 1 ms thành .054).
    """
    if unit == "s_float":
        dt = _EPOCH_UTC + timedelta(milliseconds=round(ts_val * 1000.0))
    elif unit == "ms":
        dt = _EPOCH_UTC + timedelta(milliseconds=round(ts_val))
    elif unit == "us":
        dt = _EPOCH_UTC + timedelta(microseconds=round(ts_val))
    else:
        return ""
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _is_numeric_token(token: str) -> bool:
    """Kiểm tra một ô CSV có phải là giá trị số hay không (dùng phát hiện file Binance không có header)."""
    try:
        float(token)
        return True
    except ValueError:
        return False


def _iter_csv_rows(file_path: Path, venue: Literal["binance", "bybit"]) -> Iterator[list[str]]:
    """Đọc từng dòng CSV dưới dạng luồng (streaming) trực tiếp từ file nén .zip hoặc .gz.

    Không giải nén toàn bộ ra ổ cứng nhằm tránh đầy đĩa và giữ mức tiêu thụ RAM ở mức tối thiểu.
    """
    if file_path.suffix.lower() == ".zip":
        with zipfile.ZipFile(file_path, "r") as zf:
            members = zf.namelist()
            if not members:
                return
            csv_members = [name for name in members if name.lower().endswith(".csv")]
            target_member = csv_members[0] if csv_members else members[0]
            with zf.open(target_member, "r") as raw_stream:
                text_stream = io.TextIOWrapper(raw_stream, encoding="utf-8", newline="")
                yield from csv.reader(text_stream)
        return

    if file_path.name.lower().endswith(".gz"):
        with gzip.open(file_path, "rt", encoding="utf-8", newline="") as gz_stream:
            yield from csv.reader(gz_stream)
        return

    raise ValueError(f"Định dạng file nén không được hỗ trợ cho sàn={venue}: {file_path}")


def profile_raw_file(file_path: Path, venue: Literal["binance", "bybit"]) -> FileProfile:
    """Khảo sát nhanh cấu trúc, số dòng, đơn vị thời gian và khoảng thời gian UTC của 1 file mẫu."""
    if venue not in ("binance", "bybit"):
        raise ValueError(f"Sàn giao dịch không hợp lệ: {venue}")

    path = Path(file_path)
    compressed_bytes = path.stat().st_size
    rows_iter = _iter_csv_rows(path, venue)

    # Đọc dòng đầu tiên để phân biệt dòng tiêu đề (header) với file không có tiêu đề
    first_row = next(rows_iter, None)
    if first_row is None:
        return FileProfile(
            file_name=path.name,
            venue=venue,
            compressed_bytes=compressed_bytes,
            row_count=0,
            columns=[],
            min_ts_utc="",
            max_ts_utc="",
            detected_ts_unit="unknown",
        )

    pending_rows: list[list[str]] = []
    if venue == "binance" and first_row and _is_numeric_token(first_row[0]):
        # File Binance lịch sử không có dòng header -> áp dụng bộ 7 cột chuẩn và giữ dòng đầu để đếm dữ liệu
        columns = list(BINANCE_DEFAULT_COLUMNS)
        pending_rows.append(first_row)
    else:
        columns = [col.strip() for col in first_row]

    # Xác định vị trí cột thời gian theo tên cột thực tế (fallback về vị trí mặc định nếu thiếu tên)
    ts_col_name = "transact_time" if venue == "binance" else "timestamp"
    if ts_col_name in columns:
        ts_idx = columns.index(ts_col_name)
    else:
        ts_idx = 5 if venue == "binance" else 0

    row_count = 0
    min_ts: float | None = None
    max_ts: float | None = None

    def _consume(row: list[str]) -> None:
        nonlocal row_count, min_ts, max_ts
        if not row:
            return
        row_count += 1
        ts_val = float(row[ts_idx])
        if min_ts is None or ts_val < min_ts:
            min_ts = ts_val
        if max_ts is None or ts_val > max_ts:
            max_ts = ts_val

    for row in pending_rows:
        _consume(row)
    for row in rows_iter:
        _consume(row)

    if min_ts is None or max_ts is None:
        return FileProfile(
            file_name=path.name,
            venue=venue,
            compressed_bytes=compressed_bytes,
            row_count=row_count,
            columns=columns,
            min_ts_utc="",
            max_ts_utc="",
            detected_ts_unit="unknown",
        )

    unit = _detect_ts_unit(min_ts)
    return FileProfile(
        file_name=path.name,
        venue=venue,
        compressed_bytes=compressed_bytes,
        row_count=row_count,
        columns=columns,
        min_ts_utc=_ts_to_utc_iso(min_ts, unit),
        max_ts_utc=_ts_to_utc_iso(max_ts, unit),
        detected_ts_unit=unit,
    )


def _evaluate_profile_status(profile: FileProfile) -> tuple[str, str]:
    """Đánh giá tiêu chí GO/NO-GO cho từng file mẫu dựa trên số dòng, đơn vị thời gian và cột bắt buộc."""
    if profile.row_count <= 0:
        return "NO-GO", "empty_file"
    if profile.detected_ts_unit not in ("s_float", "ms", "us"):
        return "NO-GO", f"unknown_ts_unit:{profile.detected_ts_unit}"
    col_set = set(profile.columns)
    required = BINANCE_REQUIRED_COLUMNS if profile.venue == "binance" else BYBIT_REQUIRED_COLUMNS
    missing = sorted(required - col_set)
    if missing:
        return "NO-GO", f"missing_columns:{','.join(missing)}"
    return "GO", "ok"


def render_go_nogo_report(profiles: list[FileProfile], out_md: Path) -> Path:
    """Xuất báo cáo thẩm định dữ liệu đầu vào (GO/NO-GO) dạng Markdown làm minh chứng Tuần 1."""
    out_path = Path(out_md)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    statuses = [_evaluate_profile_status(p) for p in profiles]
    overall = "GO" if profiles and all(st == "GO" for st, _ in statuses) else "NO-GO"

    lines = [
        "# Báo cáo Khảo sát Dữ liệu Mẫu (GO/NO-GO)",
        "",
        f"**Kết luận tổng thể:** {overall}",
        "",
        "| File | Sàn | Dung lượng (Bytes) | Số dòng | Đơn vị TS | Min TS (UTC) | Max TS (UTC) | Danh sách cột | Quyết định | Ghi chú |",
        "|---|---|---:|---:|---|---|---|---|---|---|",
    ]
    for profile, (decision, note) in zip(profiles, statuses):
        cols_preview = ", ".join(profile.columns)
        lines.append(
            f"| {profile.file_name} | {profile.venue} | {profile.compressed_bytes} | "
            f"{profile.row_count} | {profile.detected_ts_unit} | {profile.min_ts_utc} | "
            f"{profile.max_ts_utc} | {cols_preview} | {decision} | {note} |"
        )

    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out_path
