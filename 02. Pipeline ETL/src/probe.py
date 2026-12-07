import csv
import gzip
import io
import zipfile
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterator, Literal

BINANCE_DEFAULT_COLUMNS = [
    "agg_trade_id",
    "price",
    "quantity",
    "first_trade_id",
    "last_trade_id",
    "transact_time",
    "is_buyer_maker",
]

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

_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class FileProfile:
    """Summary profile for a raw compressed Binance or Bybit trade file."""

    file_name: str
    venue: str
    compressed_bytes: int
    row_count: int
    columns: list[str]
    min_ts_utc: str
    max_ts_utc: str
    detected_ts_unit: str


def _detect_ts_unit(ts_val: float) -> str:
    if ts_val < 1e11:
        return "s_float"
    if ts_val < 1e14:
        return "ms"
    return "us"


def _ts_to_utc_iso(ts_val: float, unit: str) -> str:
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
    try:
        float(token)
        return True
    except ValueError:
        return False


def _iter_csv_rows(file_path: Path, venue: Literal["binance", "bybit"]) -> Iterator[list[str]]:
    if file_path.suffix.lower() == ".zip":
        with zipfile.ZipFile(file_path, "r") as zf:
            csv_members = [name for name in zf.namelist() if name.lower().endswith(".csv")]
            target_member = csv_members[0] if csv_members else zf.namelist()[0]
            with zf.open(target_member, "r") as raw_stream:
                text_stream = io.TextIOWrapper(raw_stream, encoding="utf-8", newline="")
                yield from csv.reader(text_stream)
        return

    if file_path.name.lower().endswith(".gz"):
        with gzip.open(file_path, "rt", encoding="utf-8", newline="") as gz_stream:
            yield from csv.reader(gz_stream)
        return

    raise ValueError(f"Unsupported compressed file format for venue={venue}: {file_path}")


def profile_raw_file(file_path: Path, venue: Literal["binance", "bybit"]) -> FileProfile:
    """Stream-profile a raw compressed Binance (.zip) or Bybit (.csv.gz) file without extracting to disk."""
    if venue not in ("binance", "bybit"):
        raise ValueError(f"Unsupported venue: {venue}")

    path = Path(file_path)
    compressed_bytes = path.stat().st_size
    rows_iter = _iter_csv_rows(path, venue)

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
        columns = list(BINANCE_DEFAULT_COLUMNS)
        pending_rows.append(first_row)
    else:
        columns = [col.strip() for col in first_row]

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
    """Render a GO/NO-GO Markdown report from profiled raw files."""
    out_path = Path(out_md)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    statuses = [_evaluate_profile_status(p) for p in profiles]
    overall = "GO" if profiles and all(st == "GO" for st, _ in statuses) else "NO-GO"

    lines = [
        "# Raw Data Probe Report (GO/NO-GO)",
        "",
        f"**Overall Decision:** {overall}",
        "",
        "| File | Venue | Bytes | Rows | TS Unit | Min TS (UTC) | Max TS (UTC) | Columns | Decision | Note |",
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
