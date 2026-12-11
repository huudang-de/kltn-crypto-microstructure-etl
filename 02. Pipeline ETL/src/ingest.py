import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import gzip
import io
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import Literal
import uuid
import zipfile
import zlib

import duckdb

from src.config import PipelineConfig
from src.manifest import ManifestStore, compute_sha256, verify_checksum_file

# Kích thước bộ đệm 1 MB khi giải nén luồng .zip ra tệp CSV tạm để giữ RSS ổn định
_EXTRACT_CHUNK_BYTES = 1024 * 1024

# Danh sách 7 cột chuẩn của file aggTrades sàn Binance USDⓈ-M Futures (dùng cho file không header)
_BINANCE_STANDARD_COLUMNS = [
    "agg_trade_id",
    "price",
    "quantity",
    "first_trade_id",
    "last_trade_id",
    "transact_time",
    "is_buyer_maker",
]

# Tập cột bắt buộc tối thiểu cho mỗi sàn (bỏ qua các cột thừa như `RPI` của Bybit)
_BINANCE_REQUIRED_COLUMNS = {"agg_trade_id", "price", "quantity", "transact_time", "is_buyer_maker"}
_BYBIT_REQUIRED_COLUMNS = {"timestamp", "symbol", "side", "size", "price", "trdMatchID"}

# Biểu thức chính quy phân tích tên tệp nguồn chuẩn của Binance và Bybit
_BINANCE_FILENAME_RE = re.compile(r"^([A-Z0-9]+)-aggTrades-(\d{4}-\d{2}(?:-\d{2})?)\.zip$")
_BYBIT_FILENAME_RE = re.compile(r"^([A-Z0-9]+?)(\d{4}-\d{2}-\d{2})\.csv\.gz$")


class SchemaValidationError(ValueError):
    """Lỗi cấu trúc cột (Schema Drift) khi tệp nguồn thiếu cột bắt buộc."""


class CorruptedArchiveError(ValueError):
    """Lỗi tệp nén (.zip hoặc .csv.gz) bị hỏng, rỗng hoặc sai mã kiểm tra toàn vẹn."""


@dataclass(frozen=True)
class IngestOutcome:
    """Kết quả xử lý nạp và kiểm tra chất lượng một tệp nguồn vào tầng Staging/Quarantine."""

    file_path: Path
    venue: str
    symbol: str
    period: str
    year_month: str
    action: Literal["loaded", "skipped", "failed"]
    valid_rows: int
    quarantine_rows: int
    batch_id: str
    error: str | None = None


def _sql_path(path: Path) -> str:
    """Chuẩn hóa đường dẫn sang POSIX và thoát dấu nháy đơn để an toàn trong SQL DuckDB trên Windows."""
    return path.as_posix().replace("'", "''")


def _sql_ident(name: str) -> str:
    """Thoát tên cột SQL bằng dấu ngoặc kép để tránh xung đột từ khóa hoặc ký tự đặc biệt."""
    return '"' + name.replace('"', '""') + '"'


def _month_epoch_ms_bounds(year_month: str) -> tuple[int, int]:
    """Tính mốc `[start_ms, end_ms)` theo UTC cho tháng `YYYY-MM` để lọc `OUT_OF_PERIOD` bằng số nguyên."""
    year_str, month_str = year_month.split("-", 1)
    year = int(year_str)
    month = int(month_str)
    start_dt = datetime(year, month, 1, tzinfo=timezone.utc)
    if month == 12:
        end_dt = datetime(year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        end_dt = datetime(year, month + 1, 1, tzinfo=timezone.utc)
    return int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000)


def parse_file_metadata(file_path: Path) -> tuple[str, str, str, str]:
    """Trích xuất `(venue, symbol, period, year_month)` từ tên tệp chuẩn của Binance/Bybit.

    Ví dụ:
    - `BTCUSDT-aggTrades-2025-10.zip` -> `("binance", "BTCUSDT", "2025-10", "2025-10")`
    - `BTCUSDT-aggTrades-2025-10-10.zip` -> `("binance", "BTCUSDT", "2025-10-10", "2025-10")`
    - `SOLUSDT2025-09-15.csv.gz` -> `("bybit", "SOLUSDT", "2025-09-15", "2025-09")`
    """
    name = Path(file_path).name

    m_binance = _BINANCE_FILENAME_RE.match(name)
    if m_binance:
        symbol, period = m_binance.group(1), m_binance.group(2)
        return ("binance", symbol, period, period[:7])

    m_bybit = _BYBIT_FILENAME_RE.match(name)
    if m_bybit:
        symbol, period = m_bybit.group(1), m_bybit.group(2)
        return ("bybit", symbol, period, period[:7])

    raise ValueError(f"Không nhận diện được định dạng tên tệp nguồn: {name}")


def _inspect_and_extract_binance(zip_path: Path, temp_dir: Path) -> tuple[Path, list[str], bool]:
    """Kiểm tra toàn vẹn `.zip`, phát hiện header/headerless và giải nén luồng CSV ra tệp tạm.

    Tại sao giải nén ra tệp tạm theo khối 1 MB: DuckDB không đọc trực tiếp CSV bên trong
    tệp `.zip` mà không có extension ngoài; việc stream ra tệp tạm vừa kiểm tra toàn bộ CRC32
    của file zip vừa giúp DuckDB đọc đa luồng C++ với tốc độ >= 800k dòng/giây và RAM tối thiểu.
    """
    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            csv_members = [name for name in zf.namelist() if name.lower().endswith(".csv")]
            if not csv_members:
                raise CorruptedArchiveError(f"Không tìm thấy tệp CSV bên trong archive: {zip_path.name}")
            member_name = csv_members[0]

            # Đọc dòng đầu tiên để tự động nhận diện có header hay không (Review Focus 2)
            with zf.open(member_name, "r") as raw_stream:
                text_stream = io.TextIOWrapper(raw_stream, encoding="utf-8-sig", newline="")
                reader = csv.reader(text_stream)
                try:
                    first_row = next(reader)
                except StopIteration as exc:
                    raise CorruptedArchiveError(f"Tệp CSV rỗng trong archive: {zip_path.name}") from exc

            first_row_clean = [col.strip() for col in first_row]
            # Một số file lịch sử Binance không có dòng tiêu đề; cột đầu luôn là agg_trade_id toàn chữ số
            is_headerless = len(first_row_clean) == 7 and first_row_clean[0].isdigit()
            if is_headerless:
                columns = list(_BINANCE_STANDARD_COLUMNS)
                has_header = False
            else:
                columns = first_row_clean
                has_header = True
                missing = _BINANCE_REQUIRED_COLUMNS - set(columns)
                if missing:
                    raise SchemaValidationError(
                        f"Tệp Binance thiếu cột bắt buộc {sorted(missing)}: {zip_path.name}"
                    )

            # Giải nén luồng CSV ra tệp tạm đồng thời xác thực CRC32 toàn bộ archive
            extracted_csv = temp_dir / f"{zip_path.stem}.csv"
            with zf.open(member_name, "r") as src, extracted_csv.open("wb") as dst:
                shutil.copyfileobj(src, dst, length=_EXTRACT_CHUNK_BYTES)

            return extracted_csv, columns, has_header
    except (zipfile.BadZipFile, OSError, EOFError, zlib.error, UnicodeDecodeError) as exc:
        raise CorruptedArchiveError(f"Tệp .zip bị hỏng hoặc không thể giải nén ({zip_path.name}): {exc}") from exc


def _inspect_bybit_gz(gz_path: Path) -> list[str]:
    """Kiểm tra phần đầu tệp `.csv.gz` Bybit và xác thực tập cột bắt buộc (bỏ qua cột thừa như RPI)."""
    try:
        with gzip.open(gz_path, "rt", encoding="utf-8-sig", newline="") as gz_fh:
            reader = csv.reader(gz_fh)
            try:
                header_row = next(reader)
            except StopIteration as exc:
                raise CorruptedArchiveError(f"Tệp .csv.gz rỗng: {gz_path.name}") from exc
    except (gzip.BadGzipFile, OSError, EOFError, zlib.error, UnicodeDecodeError) as exc:
        raise CorruptedArchiveError(f"Tệp .csv.gz bị hỏng ({gz_path.name}): {exc}") from exc

    columns = [col.strip() for col in header_row]
    missing = _BYBIT_REQUIRED_COLUMNS - set(columns)
    if missing:
        raise SchemaValidationError(
            f"Tệp Bybit thiếu cột bắt buộc {sorted(missing)}: {gz_path.name}"
        )
    return columns


def _build_classified_sql(
    *,
    venue: str,
    year_month: str,
    csv_path: Path,
    columns: list[str],
    has_header: bool,
    is_gzip: bool,
) -> str:
    """Sinh câu lệnh SQL DuckDB đọc CSV, kiểm tra 5 quy tắc DQ và giữ 6 cột tối giản trong bảng tạm."""
    col_map = ", ".join(f"'{col.replace(chr(39), chr(39)*2)}': 'VARCHAR'" for col in columns)
    compression_opt = ", compression = 'gzip'" if is_gzip else ""
    header_opt = "true" if has_header else "false"
    read_csv_expr = (
        f"read_csv('{_sql_path(csv_path)}', "
        f"header = {header_opt}, "
        f"auto_detect = false, "
        f"delim = ',', "
        f"quote = '\"', "
        f"escape = '\"', "
        f"columns = {{{col_map}}}"
        f"{compression_opt})"
    )

    month_start_ms, month_end_ms = _month_epoch_ms_bounds(year_month)

    if venue == "binance":
        # Chuẩn hóa từng trường từ dạng chuỗi VARCHAR sang kiểu mục tiêu để phân loại DQ chính xác
        parsed_cte = f"""
        parsed AS (
            SELECT
                NULLIF(TRIM({_sql_ident('agg_trade_id')}), '') AS raw_trade_id,
                TRY_CAST(NULLIF(TRIM({_sql_ident('price')}), '') AS DOUBLE) AS val_price,
                TRY_CAST(NULLIF(TRIM({_sql_ident('quantity')}), '') AS DOUBLE) AS val_qty,
                TRY_CAST(NULLIF(TRIM({_sql_ident('transact_time')}), '') AS BIGINT) AS raw_ts_num,
                NULLIF(TRIM({_sql_ident('is_buyer_maker')}), '') AS raw_side_flag
            FROM {read_csv_expr}
        ),
        enriched AS (
            SELECT
                raw_trade_id AS trade_id,
                val_price AS price,
                val_qty AS quantity,
                CASE
                    WHEN raw_ts_num IS NOT NULL
                         AND raw_ts_num >= 100000000000
                         AND raw_ts_num < 100000000000000
                    THEN epoch_ms(raw_ts_num)
                    ELSE NULL
                END AS trade_ts_utc,
                CASE
                    WHEN LOWER(raw_side_flag) IN ('true', '1', 't') THEN 'SELL'
                    WHEN LOWER(raw_side_flag) IN ('false', '0', 'f') THEN 'BUY'
                    ELSE NULL
                END AS taker_side,
                CASE
                    WHEN raw_trade_id IS NULL
                         OR val_price IS NULL
                         OR val_qty IS NULL
                         OR raw_ts_num IS NULL
                         OR raw_side_flag IS NULL
                         OR LOWER(raw_side_flag) NOT IN ('true', '1', 't', 'false', '0', 'f')
                    THEN 'NULL_REQUIRED'
                    WHEN val_price <= 0 OR val_qty <= 0 OR NOT isfinite(val_price) OR NOT isfinite(val_qty)
                    THEN 'INVALID_PRICE_QTY'
                    WHEN raw_ts_num < 100000000000 OR raw_ts_num >= 100000000000000
                    THEN 'TIMESTAMP_UNIT_ERROR'
                    WHEN raw_ts_num < {month_start_ms} OR raw_ts_num >= {month_end_ms}
                    THEN 'OUT_OF_PERIOD'
                    ELSE NULL
                END AS base_reason
            FROM parsed
        )
        """
    else:
        # Bybit: dùng ROUND(timestamp * 1000)::BIGINT để triệt tiêu sai số dấu phẩy động IEEE-754 (Review Focus 1)
        parsed_cte = f"""
        parsed AS (
            SELECT
                NULLIF(TRIM({_sql_ident('trdMatchID')}), '') AS raw_trade_id,
                TRY_CAST(NULLIF(TRIM({_sql_ident('price')}), '') AS DOUBLE) AS val_price,
                TRY_CAST(NULLIF(TRIM({_sql_ident('size')}), '') AS DOUBLE) AS val_qty,
                TRY_CAST(NULLIF(TRIM({_sql_ident('timestamp')}), '') AS DOUBLE) AS raw_ts_num,
                NULLIF(TRIM({_sql_ident('side')}), '') AS raw_side_flag
            FROM {read_csv_expr}
        ),
        enriched AS (
            SELECT
                raw_trade_id AS trade_id,
                val_price AS price,
                val_qty AS quantity,
                CASE
                    WHEN raw_ts_num IS NOT NULL
                         AND isfinite(raw_ts_num)
                         AND raw_ts_num >= 100000000
                         AND raw_ts_num < 100000000000
                    THEN epoch_ms(ROUND(raw_ts_num * 1000)::BIGINT)
                    ELSE NULL
                END AS trade_ts_utc,
                CASE
                    WHEN UPPER(raw_side_flag) IN ('BUY', 'SELL') THEN UPPER(raw_side_flag)
                    ELSE NULL
                END AS taker_side,
                CASE
                    WHEN raw_trade_id IS NULL
                         OR val_price IS NULL
                         OR val_qty IS NULL
                         OR raw_ts_num IS NULL
                         OR NOT isfinite(raw_ts_num)
                         OR raw_side_flag IS NULL
                         OR UPPER(raw_side_flag) NOT IN ('BUY', 'SELL')
                    THEN 'NULL_REQUIRED'
                    WHEN val_price <= 0 OR val_qty <= 0 OR NOT isfinite(val_price) OR NOT isfinite(val_qty)
                    THEN 'INVALID_PRICE_QTY'
                    WHEN raw_ts_num < 100000000 OR raw_ts_num >= 100000000000
                    THEN 'TIMESTAMP_UNIT_ERROR'
                    WHEN ROUND(raw_ts_num * 1000)::BIGINT < {month_start_ms}
                         OR ROUND(raw_ts_num * 1000)::BIGINT >= {month_end_ms}
                    THEN 'OUT_OF_PERIOD'
                    ELSE NULL
                END AS base_reason
            FROM parsed
        )
        """

    # Bước khử trùng: chỉ đánh dấu DUPLICATE_TRADE_ID trên các dòng đã qua 4 rule đầu tiên
    return f"""
    CREATE TEMP TABLE classified_trades AS
    WITH {parsed_cte}
    SELECT
        trade_id::VARCHAR AS trade_id,
        trade_ts_utc::TIMESTAMP AS trade_ts_utc,
        price::DOUBLE AS price,
        quantity::DOUBLE AS quantity,
        taker_side::VARCHAR AS taker_side,
        CASE
            WHEN base_reason IS NOT NULL THEN base_reason
            WHEN ROW_NUMBER() OVER (PARTITION BY trade_id, (base_reason IS NULL)) > 1
            THEN 'DUPLICATE_TRADE_ID'
            ELSE NULL
        END::VARCHAR AS quarantine_reason
    FROM enriched
    """


def ingest_single_file(
    cfg: PipelineConfig,
    store: ManifestStore,
    file_path: Path,
    *,
    force: bool = False,
    fail_before_commit: bool = False,
) -> IngestOutcome:
    """Nạp, kiểm tra 5 quy tắc chất lượng (DQ), cách ly lỗi và ghi nguyên tử một tệp nguồn ra Parquet ZSTD.

    Luồng thực thi:
    1. Phân tích metadata `(venue, symbol, period, year_month)` và tính SHA-256.
    2. Kiểm tra `ManifestStore.should_skip`: bỏ qua nếu đã `'loaded'` với cùng mã băm (trừ khi `force=True`).
    3. Kiểm tra toàn vẹn tệp nén (`.zip`/`.csv.gz`) và tập cột bắt buộc. Nếu hỏng/thiếu cột -> ghi `'failed'`.
    4. Thực thi SQL DuckDB phân tách dữ liệu hợp lệ (11 cột Canonical) và dữ liệu lỗi (Quarantine).
    5. Xuất ra tệp tạm `.tmp_{batch_id}.parquet` nén ZSTD và dùng `os.replace` để commit nguyên tử.
    """
    src_path = Path(file_path)
    venue, symbol, period, year_month = parse_file_metadata(src_path)
    batch_id = uuid.uuid4().hex[:12]
    file_hash = compute_sha256(src_path)

    # Đối chiếu tệp .CHECKSUM nếu có đi kèm cạnh tệp nguồn
    checksum_path = src_path.with_name(f"{src_path.name}.CHECKSUM")
    source_checksum: str | None = None
    if checksum_path.is_file():
        if not verify_checksum_file(src_path, checksum_path):
            err_msg = f"Mã SHA-256 không khớp với tệp .CHECKSUM: {src_path.name}"
            store.record_status(
                file_name=src_path.name,
                venue=venue,
                symbol=symbol,
                period=period,
                file_hash=file_hash,
                status="failed",
                error_msg=err_msg,
            )
            return IngestOutcome(
                file_path=src_path,
                venue=venue,
                symbol=symbol,
                period=period,
                year_month=year_month,
                action="failed",
                valid_rows=0,
                quarantine_rows=0,
                batch_id=batch_id,
                error=err_msg,
            )
        source_checksum = file_hash

    if not force and store.should_skip(venue, symbol, period, file_hash):
        return IngestOutcome(
            file_path=src_path,
            venue=venue,
            symbol=symbol,
            period=period,
            year_month=year_month,
            action="skipped",
            valid_rows=0,
            quarantine_rows=0,
            batch_id=batch_id,
        )

    store.record_status(
        file_name=src_path.name,
        venue=venue,
        symbol=symbol,
        period=period,
        file_hash=file_hash,
        status="running",
        source_checksum=source_checksum,
    )

    staging_dir = cfg.staging_dir / f"venue={venue}" / f"symbol={symbol}" / f"year_month={year_month}"
    staging_dir.mkdir(parents=True, exist_ok=True)
    final_staging_pq = staging_dir / f"part_{period}.parquet"
    tmp_staging_pq = staging_dir / f"part_{period}.tmp_{batch_id}.parquet"

    quarantine_dir = cfg.quarantine_dir / f"venue={venue}" / f"symbol={symbol}"
    final_quarantine_pq = quarantine_dir / f"part_{period}_{batch_id}.parquet"
    tmp_quarantine_pq = quarantine_dir / f"part_{period}_{batch_id}.tmp.parquet"

    conn: duckdb.DuckDBPyConnection | None = None
    try:
        with tempfile.TemporaryDirectory() as tmp_dir_str:
            tmp_dir = Path(tmp_dir_str)
            if venue == "binance":
                csv_path, columns, has_header = _inspect_and_extract_binance(src_path, tmp_dir)
                is_gzip = False
            else:
                columns = _inspect_bybit_gz(src_path)
                csv_path = src_path
                has_header = True
                is_gzip = True

            conn = duckdb.connect(":memory:")
            conn.execute(f"SET temp_directory = '{_sql_path(tmp_dir)}'")
            classify_sql = _build_classified_sql(
                venue=venue,
                year_month=year_month,
                csv_path=csv_path,
                columns=columns,
                has_header=has_header,
                is_gzip=is_gzip,
            )
            try:
                conn.execute(classify_sql)
            except duckdb.Error as exc:
                # Bắt lỗi giải nén gzip bị cắt cụt khi DuckDB quét toàn bộ file .csv.gz
                raise CorruptedArchiveError(f"Lỗi giải nén/đọc luồng dữ liệu {src_path.name}: {exc}") from exc

            valid_rows, quarantine_rows = conn.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE quarantine_reason IS NULL),
                    COUNT(*) FILTER (WHERE quarantine_reason IS NOT NULL)
                FROM classified_trades
                """
            ).fetchone()

            symbol_escaped = symbol.replace("'", "''")
            batch_escaped = batch_id.replace("'", "''")
            canonical_projection = f"""
                '{venue}'::VARCHAR AS venue,
                'perp_usdt'::VARCHAR AS market_type,
                '{symbol_escaped}'::VARCHAR AS symbol,
                trade_id,
                trade_ts_utc,
                CAST(trade_ts_utc AS DATE) AS trade_date,
                price,
                quantity,
                (price * quantity)::DOUBLE AS quote_volume,
                taker_side,
                '{batch_escaped}'::VARCHAR AS ingest_batch_id
            """

            # Xuất 11 cột chuẩn ra tệp Parquet tạm nén ZSTD
            conn.execute(
                f"""
                COPY (
                    SELECT {canonical_projection}
                    FROM classified_trades
                    WHERE quarantine_reason IS NULL
                ) TO '{_sql_path(tmp_staging_pq)}' (FORMAT PARQUET, COMPRESSION ZSTD)
                """
            )

            if quarantine_rows > 0:
                quarantine_dir.mkdir(parents=True, exist_ok=True)
                conn.execute(
                    f"""
                    COPY (
                        SELECT {canonical_projection}, quarantine_reason
                        FROM classified_trades
                        WHERE quarantine_reason IS NOT NULL
                    ) TO '{_sql_path(tmp_quarantine_pq)}' (FORMAT PARQUET, COMPRESSION ZSTD)
                    """
                )

            conn.close()
            conn = None

        # Mô phỏng sự cố trước khi commit (test ETL-06): dọn sạch tệp tạm và ném RuntimeError
        if fail_before_commit:
            raise RuntimeError("Mô phỏng lỗi trước khi commit (fail_before_commit=True)")

        # Đổi tên nguyên tử tệp tạm sang đích chính thức
        os.replace(tmp_staging_pq, final_staging_pq)
        if quarantine_rows > 0 and tmp_quarantine_pq.exists():
            os.replace(tmp_quarantine_pq, final_quarantine_pq)

        store.record_status(
            file_name=src_path.name,
            venue=venue,
            symbol=symbol,
            period=period,
            file_hash=file_hash,
            status="loaded",
            row_count=valid_rows,
            quarantine_count=quarantine_rows,
            source_checksum=source_checksum,
        )

        return IngestOutcome(
            file_path=src_path,
            venue=venue,
            symbol=symbol,
            period=period,
            year_month=year_month,
            action="loaded",
            valid_rows=int(valid_rows),
            quarantine_rows=int(quarantine_rows),
            batch_id=batch_id,
        )

    except (CorruptedArchiveError, SchemaValidationError) as exc:
        if conn is not None:
            conn.close()
        tmp_staging_pq.unlink(missing_ok=True)
        tmp_quarantine_pq.unlink(missing_ok=True)
        store.record_status(
            file_name=src_path.name,
            venue=venue,
            symbol=symbol,
            period=period,
            file_hash=file_hash,
            status="failed",
            source_checksum=source_checksum,
            error_msg=str(exc),
        )
        return IngestOutcome(
            file_path=src_path,
            venue=venue,
            symbol=symbol,
            period=period,
            year_month=year_month,
            action="failed",
            valid_rows=0,
            quarantine_rows=0,
            batch_id=batch_id,
            error=str(exc),
        )
    except Exception as exc:
        if conn is not None:
            conn.close()
        tmp_staging_pq.unlink(missing_ok=True)
        tmp_quarantine_pq.unlink(missing_ok=True)
        store.record_status(
            file_name=src_path.name,
            venue=venue,
            symbol=symbol,
            period=period,
            file_hash=file_hash,
            status="failed",
            source_checksum=source_checksum,
            error_msg=str(exc),
        )
        raise
