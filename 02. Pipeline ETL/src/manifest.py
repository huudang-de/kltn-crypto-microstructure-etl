import calendar
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
from pathlib import Path
from typing import Iterator, Literal

import duckdb

# Kích thước khối đọc 1 MB khi băm SHA-256 để xử lý ổn định các tệp lớn (~740 MB) với RAM tối thiểu
_HASH_CHUNK_BYTES = 1024 * 1024

# Tập trạng thái hợp lệ trong bảng điều khiển etl_manifest
_VALID_MANIFEST_STATUSES = {"running", "loaded", "failed"}


def compute_sha256(file_path: Path) -> str:
    """Tính mã băm SHA-256 dạng hex chữ thường bằng cơ chế đọc luồng theo khối 1 MB.

    Tại sao đọc theo khối 1 MB: file aggTrades tháng của Binance có thể lên tới ~740 MB,
    nếu dùng `read_bytes()` nạp toàn bộ vào RAM sẽ làm tăng đột biến RSS và có nguy cơ tràn bộ nhớ.
    """
    path = Path(file_path)
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(_HASH_CHUNK_BYTES):
            hasher.update(chunk)
    return hasher.hexdigest()


def verify_checksum_file(file_path: Path, checksum_path: Path) -> bool:
    """Đối chiếu mã băm SHA-256 thực tế của tệp nén với tệp `.CHECKSUM` đi kèm từ nguồn.

    Tệp `.CHECKSUM` của Binance có định dạng chuẩn `<64_hex_chars>  <file_name>`.
    Trả về False nếu tệp hoặc file checksum bị thiếu, rỗng, sai định dạng hay không khớp mã băm.
    """
    target = Path(file_path)
    chk = Path(checksum_path)
    if not target.is_file() or not chk.is_file():
        return False

    content = chk.read_text(encoding="utf-8").strip()
    if not content:
        return False

    first_line = content.splitlines()[0].strip()
    tokens = first_line.split()
    if not tokens:
        return False

    expected_hash = tokens[0].lower()
    if len(expected_hash) != 64:
        return False

    actual_hash = compute_sha256(target).lower()
    # Dùng so sánh hằng thời gian để tránh lệch kiểu và chuẩn hóa đối chiếu chuỗi hex
    return hmac.compare_digest(actual_hash, expected_hash)


@dataclass(frozen=True)
class CompletenessReport:
    """Báo cáo mức độ đầy đủ dữ liệu theo cặp sàn/symbol/tháng dựa trên bảng `etl_manifest`.

    Thuộc tính:
        venue: Tên sàn ('binance' hoặc 'bybit').
        symbol: Mã hợp đồng ('BTCUSDT' hoặc 'SOLUSDT').
        year_month: Tháng cần kiểm tra theo định dạng 'YYYY-MM'.
        expected_files: Số lượng tệp kỳ vọng (1 cho Binance theo tháng; số ngày trong tháng cho Bybit).
        loaded_files: Số tệp đã ghi nhận trạng thái 'loaded' hợp lệ trong DuckDB.
        missing_periods: Danh sách các kỳ ('YYYY-MM' hoặc 'YYYY-MM-DD') còn thiếu hoặc chưa 'loaded'.
    """

    venue: str
    symbol: str
    year_month: str
    expected_files: int
    loaded_files: int
    missing_periods: list[str]

    @property
    def ratio(self) -> float:
        """Tỷ lệ hoàn tất dữ liệu trong khoảng [0.0, 1.0]."""
        if self.expected_files <= 0:
            return 0.0
        return self.loaded_files / self.expected_files

    @property
    def is_complete(self) -> bool:
        """Trả về True chỉ khi đủ 100% số kỳ kỳ vọng và không còn kỳ nào bị thiếu."""
        return (
            self.expected_files > 0
            and self.loaded_files >= self.expected_files
            and len(self.missing_periods) == 0
        )


def _utc_now_naive() -> datetime:
    """Lấy thời điểm UTC hiện tại dạng naive datetime để lưu đồng nhất vào cột TIMESTAMP DuckDB.

    Tại sao bỏ tzinfo sau khi chuyển về UTC: tránh việc DuckDB hoặc driver quy đổi nhầm
    theo múi giờ cục bộ của hệ điều hành Windows (ví dụ UTC+7).
    """
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _expected_periods_for_month(venue: str, year_month: str) -> list[str]:
    """Sinh danh sách kỳ kỳ vọng theo quy ước đóng gói của từng sàn trong một tháng `YYYY-MM`."""
    try:
        year_str, month_str = year_month.split("-", 1)
        year = int(year_str)
        month = int(month_str)
        if not (1 <= month <= 12):
            raise ValueError
    except ValueError as exc:
        raise ValueError(f"Định dạng year_month không hợp lệ (cần YYYY-MM): {year_month}") from exc

    if venue == "binance":
        return [f"{year:04d}-{month:02d}"]
    if venue == "bybit":
        days_in_month = calendar.monthrange(year, month)[1]
        return [f"{year:04d}-{month:02d}-{day:02d}" for day in range(1, days_in_month + 1)]
    raise ValueError(f"Sàn giao dịch không hợp lệ khi kiểm tra độ đầy đủ: {venue}")


class ManifestStore:
    """Kho lưu trữ trạng thái nạp tệp (`etl_manifest`) và nhật ký chạy (`run_log`) trên DuckDB.

    Hỗ trợ hai chế độ quản lý kết nối để vừa an toàn khóa file trên Windows vừa đạt hiệu năng cao:
    1. Gọi từng phương thức độc lập: tự động mở và đóng kết nối DuckDB ngay sau mỗi lệnh,
       đảm bảo không giữ lock file `.duckdb` khi xóa file tạm hoặc chạy nhiều tiến trình.
    2. Dùng context manager (`with ManifestStore(db_path) as store:`): giữ một kết nối mở
       trong suốt phiên làm việc và nạp sẵn chỉ mục `(venue, symbol, period) -> (status, file_hash)`
       vào bộ nhớ để phục vụ hàng nghìn lượt kiểm tra `should_skip` ở tốc độ O(1).
    """

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self._conn: duckdb.DuckDBPyConnection | None = None
        # Bộ đệm phiên chỉ bật khi đang ở trong khối `with` nhằm tránh lệch trạng thái giữa các instance
        self._session_cache: dict[tuple[str, str, str], tuple[str, str]] | None = None

    def __enter__(self) -> "ManifestStore":
        self.open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def open(self) -> None:
        """Mở kết nối DuckDB cho phiên làm việc hàng loạt và nạp sẵn cache nếu bảng đã tồn tại."""
        if self._conn is not None:
            return
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect(str(self.db_path))
        self._refresh_session_cache(self._conn)

    def close(self) -> None:
        """Đóng kết nối DuckDB đang giữ (nếu có) và giải phóng bộ đệm phiên để tránh khóa file Windows."""
        self._session_cache = None
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    @contextmanager
    def _connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Cấp kết nối DuckDB tái sử dụng trong phiên `with`, hoặc mở/đóng ngay cho lệnh đơn lẻ."""
        if self._conn is not None:
            yield self._conn
            return

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = duckdb.connect(str(self.db_path))
        try:
            yield conn
        finally:
            conn.close()

    def _refresh_session_cache(self, conn: duckdb.DuckDBPyConnection) -> None:
        """Nạp toàn bộ khóa kiểm tra từ `etl_manifest` vào RAM nếu bảng đã được khởi tạo."""
        table_exists = conn.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'etl_manifest'"
        ).fetchone()[0]
        if not table_exists:
            self._session_cache = {}
            return

        rows = conn.execute(
            "SELECT venue, symbol, period, status, file_hash FROM etl_manifest"
        ).fetchall()
        self._session_cache = {
            (venue, symbol, period): (status, file_hash)
            for venue, symbol, period, status, file_hash in rows
        }

    def init_tables(self) -> None:
        """Khởi tạo hai bảng điều khiển `etl_manifest` và `run_log` trong DuckDB nếu chưa có."""
        with self._connection() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS etl_manifest (
                    venue VARCHAR NOT NULL,
                    symbol VARCHAR NOT NULL,
                    period VARCHAR NOT NULL,
                    file_name VARCHAR NOT NULL,
                    file_hash VARCHAR NOT NULL,
                    status VARCHAR NOT NULL,
                    row_count BIGINT NOT NULL DEFAULT 0,
                    quarantine_count BIGINT NOT NULL DEFAULT 0,
                    source_checksum VARCHAR,
                    error_msg VARCHAR,
                    updated_at TIMESTAMP NOT NULL,
                    PRIMARY KEY (venue, symbol, period)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS run_log (
                    run_id VARCHAR PRIMARY KEY,
                    mode VARCHAR NOT NULL,
                    from_ym VARCHAR NOT NULL,
                    to_ym VARCHAR NOT NULL,
                    files_seen INTEGER NOT NULL,
                    files_loaded INTEGER NOT NULL,
                    files_skipped INTEGER NOT NULL,
                    files_failed INTEGER NOT NULL,
                    rows_loaded BIGINT NOT NULL,
                    status VARCHAR NOT NULL,
                    elapsed_sec DOUBLE NOT NULL,
                    logged_at TIMESTAMP NOT NULL
                )
                """
            )
            if self._session_cache is not None:
                self._refresh_session_cache(conn)

    def should_skip(self, venue: str, symbol: str, period: str, file_hash: str) -> bool:
        """Kiểm tra có thể bỏ qua tệp trong chế độ nạp tăng dần (incremental) hay không.

        Quy tắc lũy đẳng: chỉ trả về True khi bản ghi có cùng `(venue, symbol, period)` đang
        ở trạng thái `'loaded'` VÀ `file_hash` trùng khớp hoàn toàn (tệp nguồn không thay đổi).
        Các trạng thái `'failed'` hoặc `'running'` luôn trả về False để tự động chạy lại.
        """
        if self._session_cache is not None:
            cached = self._session_cache.get((venue, symbol, period))
            return cached is not None and cached[0] == "loaded" and cached[1] == file_hash

        with self._connection() as conn:
            row = conn.execute(
                """
                SELECT status, file_hash
                FROM etl_manifest
                WHERE venue = ? AND symbol = ? AND period = ?
                """,
                [venue, symbol, period],
            ).fetchone()
        return row is not None and row[0] == "loaded" and row[1] == file_hash

    def record_status(
        self,
        *,
        file_name: str,
        venue: str,
        symbol: str,
        period: str,
        file_hash: str,
        status: Literal["running", "loaded", "failed"],
        row_count: int = 0,
        quarantine_count: int = 0,
        source_checksum: str | None = None,
        error_msg: str | None = None,
    ) -> None:
        """Ghi hoặc cập nhật trạng thái xử lý của một tệp vào `etl_manifest` theo khóa chính.

        Dùng `INSERT OR REPLACE` dựa trên `PRIMARY KEY (venue, symbol, period)` để đảm bảo
        khi chạy bù lại tệp từng `'failed'` hoặc nạp đè phiên bản mới, không phát sinh dòng trùng.
        """
        if status not in _VALID_MANIFEST_STATUSES:
            raise ValueError(f"Trạng thái manifest không hợp lệ: {status}")

        now_utc = _utc_now_naive()
        with self._connection() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO etl_manifest (
                    venue, symbol, period, file_name, file_hash, status,
                    row_count, quarantine_count, source_checksum, error_msg, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    venue,
                    symbol,
                    period,
                    file_name,
                    file_hash,
                    status,
                    int(row_count),
                    int(quarantine_count),
                    source_checksum,
                    error_msg,
                    now_utc,
                ],
            )
            if self._session_cache is not None:
                self._session_cache[(venue, symbol, period)] = (status, file_hash)

    def check_completeness(self, venue: str, symbol: str, year_month: str) -> CompletenessReport:
        """Kiểm tra độ đầy đủ dữ liệu của một `(venue, symbol, year_month)` so với lịch kỳ vọng.

        Binance đóng gói theo tháng nên kỳ vọng 1 tệp (`YYYY-MM`); Bybit đóng gói theo ngày
        nên số tệp kỳ vọng bằng đúng số ngày dương lịch trong tháng (`calendar.monthrange`).
        """
        expected_periods = _expected_periods_for_month(venue, year_month)
        expected_set = set(expected_periods)
        period_prefix = f"{year_month}%"

        with self._connection() as conn:
            rows = conn.execute(
                """
                SELECT period
                FROM etl_manifest
                WHERE venue = ?
                  AND symbol = ?
                  AND status = 'loaded'
                  AND period LIKE ?
                """,
                [venue, symbol, period_prefix],
            ).fetchall()

        loaded_set = {row[0] for row in rows} & expected_set
        missing_periods = [p for p in expected_periods if p not in loaded_set]

        return CompletenessReport(
            venue=venue,
            symbol=symbol,
            year_month=year_month,
            expected_files=len(expected_periods),
            loaded_files=len(loaded_set),
            missing_periods=missing_periods,
        )

    def log_run(
        self,
        *,
        run_id: str,
        mode: str,
        from_ym: str,
        to_ym: str,
        files_seen: int,
        files_loaded: int,
        files_skipped: int,
        files_failed: int,
        rows_loaded: int,
        status: str,
        elapsed_sec: float,
    ) -> None:
        """Ghi nhận bản tổng kết một lần chạy pipeline vào bảng `run_log` với mốc thời gian UTC."""
        now_utc = _utc_now_naive()
        with self._connection() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO run_log (
                    run_id, mode, from_ym, to_ym,
                    files_seen, files_loaded, files_skipped, files_failed,
                    rows_loaded, status, elapsed_sec, logged_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    run_id,
                    mode,
                    from_ym,
                    to_ym,
                    int(files_seen),
                    int(files_loaded),
                    int(files_skipped),
                    int(files_failed),
                    int(rows_loaded),
                    status,
                    float(elapsed_sec),
                    now_utc,
                ],
            )
