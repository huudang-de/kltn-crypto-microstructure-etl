import csv
import gzip
import hashlib
import io
import sys
import zipfile
from pathlib import Path
from typing import Callable

import pytest

# Thêm thư mục `02. Pipeline ETL` vào sys.path để các bài test import được `src.*` từ thư mục kiểm thử riêng
PIPELINE_ROOT = Path(__file__).resolve().parents[2] / "02. Pipeline ETL"
if str(PIPELINE_ROOT) not in sys.path:
    sys.path.insert(0, str(PIPELINE_ROOT))

from src.config import PipelineConfig, load_config  # noqa: E402

# Bộ cột chuẩn của file aggTrades sàn Binance USDⓈ-M Futures
BINANCE_COLUMNS = [
    "agg_trade_id",
    "price",
    "quantity",
    "first_trade_id",
    "last_trade_id",
    "transact_time",
    "is_buyer_maker",
]

# 10 cột cơ bản của Bybit Linear Perpetual; dữ liệu thực tế từ 2025 có thêm cột thứ 11 là `RPI`
BYBIT_BASE_COLUMNS = [
    "timestamp",
    "symbol",
    "side",
    "size",
    "price",
    "tickDirection",
    "trdMatchID",
    "grossValue",
    "homeNotional",
    "foreignNotional",
]


def _format_csv_row(row: tuple) -> list[str]:
    """Chuyển đổi giá trị Python (đặc biệt bool -> 'true'/'false') sang đúng chuỗi CSV giống file gốc."""
    formatted: list[str] = []
    for val in row:
        if isinstance(val, bool):
            formatted.append("true" if val else "false")
        else:
            formatted.append(str(val))
    return formatted


@pytest.fixture
def make_binance_zip() -> Callable[..., Path]:
    """Fixture nhà máy sinh file nén `.zip` mô phỏng dữ liệu Binance aggTrades phục vụ test."""

    def _factory(
        dest: Path,
        rows: list[tuple],
        include_header: bool = True,
        write_checksum: bool = False,
    ) -> Path:
        dest.parent.mkdir(parents=True, exist_ok=True)
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        if include_header:
            writer.writerow(BINANCE_COLUMNS)
        for row in rows:
            writer.writerow(_format_csv_row(row))

        inner_name = dest.with_suffix(".csv").name
        with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(inner_name, buf.getvalue().encode("utf-8"))

        # Tùy chọn tạo kèm file .CHECKSUM chuẩn SHA-256 giống kho dữ liệu data.binance.vision
        if write_checksum:
            digest = hashlib.sha256(dest.read_bytes()).hexdigest()
            checksum_path = dest.with_name(f"{dest.name}.CHECKSUM")
            checksum_path.write_text(f"{digest}  {dest.name}\n", encoding="utf-8")

        return dest

    return _factory


@pytest.fixture
def make_bybit_gz() -> Callable[..., Path]:
    """Fixture nhà máy sinh file nén `.csv.gz` mô phỏng dữ liệu Bybit trading phục vụ test."""

    def _factory(
        dest: Path,
        rows: list[tuple],
        extra_rpi_col: bool = True,
        rename_col: dict[str, str] | None = None,
    ) -> Path:
        dest.parent.mkdir(parents=True, exist_ok=True)
        columns = list(BYBIT_BASE_COLUMNS)
        if extra_rpi_col:
            columns.append("RPI")
        if rename_col:
            # Hỗ trợ giả lập sự cố đổi tên cột (Schema Drift) trong các bài test lỗi
            columns = [rename_col.get(col, col) for col in columns]

        with gzip.open(dest, "wt", encoding="utf-8", newline="") as gz_fh:
            writer = csv.writer(gz_fh, lineterminator="\n")
            writer.writerow(columns)
            for row in rows:
                writer.writerow(_format_csv_row(row[: len(columns)]))

        return dest

    return _factory


@pytest.fixture
def sample_config(tmp_path: Path) -> PipelineConfig:
    """Tạo PipelineConfig cô lập hoàn toàn trong thư mục tạm `tmp_path` của pytest."""
    cfg = load_config(PIPELINE_ROOT / "config" / "pipeline_config.yaml", base_dir=tmp_path)
    for d in (cfg.raw_dir, cfg.staging_dir, cfg.mart_dir, cfg.quarantine_dir):
        d.mkdir(parents=True, exist_ok=True)
    return cfg
