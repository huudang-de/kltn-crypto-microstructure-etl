import csv
import gzip
import hashlib
import io
import sys
import zipfile
from pathlib import Path
from typing import Callable

import pytest

PIPELINE_ROOT = Path(__file__).resolve().parents[2] / "02. Pipeline ETL"
if str(PIPELINE_ROOT) not in sys.path:
    sys.path.insert(0, str(PIPELINE_ROOT))

from src.config import PipelineConfig, load_config  # noqa: E402

BINANCE_COLUMNS = [
    "agg_trade_id",
    "price",
    "quantity",
    "first_trade_id",
    "last_trade_id",
    "transact_time",
    "is_buyer_maker",
]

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
    formatted: list[str] = []
    for val in row:
        if isinstance(val, bool):
            formatted.append("true" if val else "false")
        else:
            formatted.append(str(val))
    return formatted


@pytest.fixture
def make_binance_zip() -> Callable[..., Path]:
    """Factory fixture creating synthetic Binance Futures aggTrades ZIP archives."""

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

        if write_checksum:
            digest = hashlib.sha256(dest.read_bytes()).hexdigest()
            checksum_path = dest.with_name(f"{dest.name}.CHECKSUM")
            checksum_path.write_text(f"{digest}  {dest.name}\n", encoding="utf-8")

        return dest

    return _factory


@pytest.fixture
def make_bybit_gz() -> Callable[..., Path]:
    """Factory fixture creating synthetic Bybit Linear Perpetual .csv.gz archives."""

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
    """Return a PipelineConfig rooted inside pytest tmp_path."""
    cfg = load_config(PIPELINE_ROOT / "config" / "pipeline_config.yaml", base_dir=tmp_path)
    for d in (cfg.raw_dir, cfg.staging_dir, cfg.mart_dir, cfg.quarantine_dir):
        d.mkdir(parents=True, exist_ok=True)
    return cfg
