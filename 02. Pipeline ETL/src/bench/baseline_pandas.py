import csv
import io
from pathlib import Path
import shutil
from typing import Sequence
import uuid
import zipfile

import numpy as np
import pandas as pd

from src.config import PipelineConfig
from src.ingest import parse_file_metadata
from src.pipeline import iter_year_months

# 7 cột chuẩn của file aggTrades sàn Binance USDⓈ-M Futures khi thiếu dòng tiêu đề
_BINANCE_STANDARD_COLUMNS = [
    "agg_trade_id",
    "price",
    "quantity",
    "first_trade_id",
    "last_trade_id",
    "transact_time",
    "is_buyer_maker",
]


def _discover_matching_files(
    cfg: PipelineConfig,
    target_yms: set[str],
    target_symbols: set[str],
) -> list[tuple[str, str, str, str, Path]]:
    """Quét `cfg.raw_dir` tìm các tệp `.zip`/`.csv.gz` khớp sàn, cặp giao dịch và dải tháng."""
    if not cfg.raw_dir.exists():
        return []

    target_venues = set(cfg.venues)
    matched: list[tuple[tuple[str, str, str, str, str], tuple[str, str, str, str, Path]]] = []

    for path in cfg.raw_dir.rglob("*"):
        if not path.is_file():
            continue
        name = path.name
        if not (name.endswith(".zip") or name.endswith(".csv.gz")):
            continue
        try:
            venue, symbol, period, ym = parse_file_metadata(path)
        except ValueError:
            continue
        if venue in target_venues and symbol in target_symbols and ym in target_yms:
            matched.append(((ym, venue, symbol, period, name), (venue, symbol, period, ym, path)))

    matched.sort(key=lambda item: item[0])
    return [item[1] for item in matched]


def _read_binance_zip_df(zip_path: Path) -> pd.DataFrame:
    """Giải nén và đọc tệp `.zip` của Binance bằng Pandas, tự động nhận diện có/không có header."""
    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_members = [name for name in zf.namelist() if name.lower().endswith(".csv")]
        if not csv_members:
            raise ValueError(f"Không tìm thấy tệp CSV bên trong archive: {zip_path.name}")
        member_name = csv_members[0]

        with zf.open(member_name, "r") as raw_stream:
            text_stream = io.TextIOWrapper(raw_stream, encoding="utf-8-sig", newline="")
            first_row = next(csv.reader(text_stream), [])

        first_clean = [col.strip() for col in first_row]
        is_headerless = len(first_clean) == 7 and first_clean[0].isdigit()

        with zf.open(member_name, "r") as raw_stream:
            if is_headerless:
                return pd.read_csv(
                    raw_stream,
                    header=None,
                    names=_BINANCE_STANDARD_COLUMNS,
                    usecols=["agg_trade_id", "price", "quantity", "transact_time", "is_buyer_maker"],
                )
            return pd.read_csv(
                raw_stream,
                usecols=["agg_trade_id", "price", "quantity", "transact_time", "is_buyer_maker"],
            )


def _normalize_binance_df(raw_df: pd.DataFrame, symbol: str, batch_id: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Chuẩn hóa DataFrame Binance sang 11 cột Canonical Schema (UTC ms) và bản rút gọn cho Mart."""
    ts_ms = pd.to_numeric(raw_df["transact_time"], errors="coerce")
    price = pd.to_numeric(raw_df["price"], errors="coerce")
    qty = pd.to_numeric(raw_df["quantity"], errors="coerce")
    valid_mask = ts_ms.notna() & price.notna() & qty.notna() & (price > 0) & (qty > 0)

    df_v = raw_df.loc[valid_mask]
    ts_ms_i64 = ts_ms.loc[valid_mask].astype("int64").to_numpy()
    ts_dt64 = ts_ms_i64.astype("datetime64[ms]")
    ts_utc = pd.to_datetime(ts_ms_i64, unit="ms", utc=True)
    price_f = price.loc[valid_mask].astype("float64").to_numpy()
    qty_f = qty.loc[valid_mask].astype("float64").to_numpy()
    quote_vol = price_f * qty_f

    # Quy ước: is_buyer_maker=True nghĩa là bên mua đặt lệnh giới hạn, bên chủ động (taker) là SELL
    buyer_maker_str = df_v["is_buyer_maker"].astype(str).str.strip().str.lower()
    taker_side = np.where(buyer_maker_str.isin(["true", "1"]), "SELL", "BUY")

    # Định dạng chuỗi UTC bằng NumPy C-level thay cho dt.strftime để tránh nghẽn cổ chai trên triệu dòng
    ts_str = np.datetime_as_string(ts_dt64, unit="ms")
    trade_date_str = ts_str.astype("U10")
    canonical = pd.DataFrame(
        {
            "venue": "binance",
            "market_type": "perp_usdt",
            "symbol": symbol,
            "trade_id": df_v["agg_trade_id"].astype(str).to_numpy(),
            "trade_ts_utc": ts_str,
            "trade_date": trade_date_str,
            "price": price_f,
            "quantity": qty_f,
            "quote_volume": quote_vol,
            "taker_side": taker_side,
            "ingest_batch_id": batch_id,
        }
    )

    mart_slice = pd.DataFrame(
        {
            "trade_ts_utc": ts_utc,
            "venue": "binance",
            "symbol": symbol,
            "price": price_f,
            "quantity": qty_f,
            "quote_volume": quote_vol,
            "taker_side": taker_side,
        }
    )
    return canonical, mart_slice


def _normalize_bybit_df(raw_df: pd.DataFrame, symbol: str, batch_id: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Chuẩn hóa DataFrame Bybit (có hoặc không có cột RPI) sang 11 cột Canonical Schema."""
    ts_sec = pd.to_numeric(raw_df["timestamp"], errors="coerce")
    price = pd.to_numeric(raw_df["price"], errors="coerce")
    qty = pd.to_numeric(raw_df["size"], errors="coerce")
    side = raw_df["side"].astype(str).str.strip().str.upper()

    valid_mask = (
        ts_sec.notna()
        & price.notna()
        & qty.notna()
        & (price > 0)
        & (qty > 0)
        & side.isin(["BUY", "SELL"])
    )

    df_v = raw_df.loc[valid_mask]
    # Làm tròn sang mili-giây nguyên UTC để tránh sai số dấu phẩy động IEEE-754
    ts_ms_i64 = (ts_sec.loc[valid_mask].astype("float64") * 1000.0).round().astype("int64").to_numpy()
    ts_dt64 = ts_ms_i64.astype("datetime64[ms]")
    ts_utc = pd.to_datetime(ts_ms_i64, unit="ms", utc=True)
    price_f = price.loc[valid_mask].astype("float64").to_numpy()
    qty_f = qty.loc[valid_mask].astype("float64").to_numpy()
    quote_vol = price_f * qty_f
    taker_side = side.loc[valid_mask].to_numpy()

    ts_str = np.datetime_as_string(ts_dt64, unit="ms")
    trade_date_str = ts_str.astype("U10")
    canonical = pd.DataFrame(
        {
            "venue": "bybit",
            "market_type": "perp_usdt",
            "symbol": symbol,
            "trade_id": df_v["trdMatchID"].astype(str).to_numpy(),
            "trade_ts_utc": ts_str,
            "trade_date": trade_date_str,
            "price": price_f,
            "quantity": qty_f,
            "quote_volume": quote_vol,
            "taker_side": taker_side,
            "ingest_batch_id": batch_id,
        }
    )

    mart_slice = pd.DataFrame(
        {
            "trade_ts_utc": ts_utc,
            "venue": "bybit",
            "symbol": symbol,
            "price": price_f,
            "quantity": qty_f,
            "quote_volume": quote_vol,
            "taker_side": taker_side,
        }
    )
    return canonical, mart_slice


def _build_marts_pandas(cfg: PipelineConfig, mart_slices: list[pd.DataFrame], mart_csv_dir: Path) -> None:
    """Tổng hợp 3 bảng Data Mart bằng Pandas và xuất ra định dạng CSV để đối chứng với DuckDB."""
    mart_csv_dir.mkdir(parents=True, exist_ok=True)
    if not mart_slices:
        return

    all_df = pd.concat(mart_slices, ignore_index=True)
    all_df["bucket_1m"] = all_df["trade_ts_utc"].dt.floor("min")
    all_df["buy_qv"] = np.where(all_df["taker_side"] == "BUY", all_df["quote_volume"], 0.0)
    all_df["sell_qv"] = np.where(all_df["taker_side"] == "SELL", all_df["quote_volume"], 0.0)

    # Sắp xếp theo thời gian để first/last khớp với arg_min/arg_max trong DuckDB
    all_df.sort_values(["venue", "symbol", "trade_ts_utc"], inplace=True, kind="mergesort")

    # 1. mart_market_1m.csv
    m1 = (
        all_df.groupby(["bucket_1m", "venue", "symbol"], sort=True, as_index=False)
        .agg(
            open_price=("price", "first"),
            high_price=("price", "max"),
            low_price=("price", "min"),
            close_price=("price", "last"),
            total_quote_vol=("quote_volume", "sum"),
            total_qty=("quantity", "sum"),
            buy_quote_vol=("buy_qv", "sum"),
            sell_quote_vol=("sell_qv", "sum"),
            trade_count=("price", "count"),
        )
    )
    m1["vwap"] = m1["total_quote_vol"] / m1["total_qty"].replace(0, np.nan)
    m1["net_volume_delta"] = m1["buy_quote_vol"] - m1["sell_quote_vol"]
    m1["trade_date"] = m1["bucket_1m"].dt.date
    m1.sort_values(["venue", "symbol", "bucket_1m"], inplace=True)
    m1["cvd_day"] = m1.groupby(["venue", "symbol", "trade_date"], sort=False)["net_volume_delta"].cumsum()
    denom = (m1["buy_quote_vol"] + m1["sell_quote_vol"]).replace(0, np.nan)
    m1["tfi_1m"] = (m1["net_volume_delta"] / denom).fillna(0.0)
    m1.drop(columns=["total_qty", "trade_date"], inplace=True)
    m1.to_csv(mart_csv_dir / "mart_market_1m.csv", index=False)

    # 2. mart_cross_venue_1m.csv
    bz = m1.loc[m1["venue"] == "binance", ["bucket_1m", "symbol", "vwap"]].rename(columns={"vwap": "vwap_binance"})
    by = m1.loc[m1["venue"] == "bybit", ["bucket_1m", "symbol", "vwap"]].rename(columns={"vwap": "vwap_bybit"})
    cv = pd.merge(bz, by, on=["bucket_1m", "symbol"], how="inner")
    cv["mid_price"] = (cv["vwap_binance"] + cv["vwap_bybit"]) / 2.0
    cv["spread_bps"] = ((cv["vwap_bybit"] - cv["vwap_binance"]) / cv["mid_price"].replace(0, np.nan)) * 10000.0
    cv["is_arbitrage_opportunity"] = cv["spread_bps"].abs() > float(cfg.taker_fee_bps)
    cv["is_dislocation_regime"] = cv["spread_bps"].abs() > float(cfg.dislocation_bps)
    cv.to_csv(mart_csv_dir / "mart_cross_venue_1m.csv", index=False)

    # 3. mart_session_1h.csv
    all_df["bucket_5m"] = all_df["trade_ts_utc"].dt.floor("5min")
    vwap_5m = (
        all_df.groupby(["symbol", "bucket_5m"], sort=True, as_index=False)
        .agg(qv=("quote_volume", "sum"), qty=("quantity", "sum"))
    )
    vwap_5m["vwap_5m"] = vwap_5m["qv"] / vwap_5m["qty"].replace(0, np.nan)
    vwap_5m["prev_vwap"] = vwap_5m.groupby("symbol", sort=False)["vwap_5m"].shift(1)
    vwap_5m["r_5m"] = np.log(vwap_5m["vwap_5m"] / vwap_5m["prev_vwap"].replace(0, np.nan))
    vwap_5m["r_5m_sq"] = vwap_5m["r_5m"] ** 2
    vwap_5m["bucket_1h"] = vwap_5m["bucket_5m"].dt.floor("h")
    rv_1h = (
        vwap_5m.groupby(["bucket_1h", "symbol"], as_index=False)["r_5m_sq"]
        .sum()
        .assign(realized_volatility=lambda d: np.sqrt(d["r_5m_sq"]))[["bucket_1h", "symbol", "realized_volatility"]]
    )

    m1["bucket_1h"] = m1["bucket_1m"].dt.floor("h")
    m1["vol_binance"] = np.where(m1["venue"] == "binance", m1["total_quote_vol"], 0.0)
    m1["vol_bybit"] = np.where(m1["venue"] == "bybit", m1["total_quote_vol"], 0.0)
    vol_1h = m1.groupby(["bucket_1h", "symbol"], as_index=False)[["vol_binance", "vol_bybit"]].sum()
    total_1h = (vol_1h["vol_binance"] + vol_1h["vol_bybit"]).replace(0, np.nan)
    vol_1h["binance_vol_share"] = (vol_1h["vol_binance"] / total_1h).fillna(0.0)
    vol_1h["bybit_vol_share"] = (vol_1h["vol_bybit"] / total_1h).fillna(0.0)

    cv["bucket_1h"] = cv["bucket_1m"].dt.floor("h")
    cv["abs_spread_bps"] = cv["spread_bps"].abs()
    spread_1h = cv.groupby(["bucket_1h", "symbol"], as_index=False).agg(
        avg_spread_bps=("spread_bps", "mean"),
        max_spread_bps=("abs_spread_bps", "max"),
    )

    sess_1h = vol_1h[["bucket_1h", "symbol", "binance_vol_share", "bybit_vol_share"]].merge(
        rv_1h, on=["bucket_1h", "symbol"], how="left"
    ).merge(spread_1h, on=["bucket_1h", "symbol"], how="left")
    sess_1h["realized_volatility"] = sess_1h["realized_volatility"].fillna(0.0)
    sess_1h.to_csv(mart_csv_dir / "mart_session_1h.csv", index=False)


def _dir_size_bytes(directory: Path) -> int:
    """Tính tổng dung lượng byte của toàn bộ tệp trong một thư mục."""
    if not directory.exists():
        return 0
    return sum(p.stat().st_size for p in directory.rglob("*") if p.is_file())


def run_pandas_full_baseline(
    cfg: PipelineConfig,
    *,
    from_ym: str,
    to_ym: str,
    symbols: Sequence[str],
) -> dict[str, int | float]:
    """Chạy phương án cơ sở (Pandas + CSV + Full Reload): nạp lại toàn bộ tệp trong `[from_ym, to_ym]`.

    Mỗi lần gọi sẽ xóa sạch `staging_csv/` và `mart_csv/` rồi giải nén, chuẩn hóa toàn bộ tệp
    khớp điều kiện bằng `pandas.read_csv`, ghi Staging CSV và tính lại 3 bảng Mart CSV.
    """
    target_yms = set(iter_year_months(from_ym, to_ym))
    target_symbols = set(symbols)
    matched_files = _discover_matching_files(cfg, target_yms, target_symbols)

    staging_csv_dir = cfg.staging_dir.parent / "staging_csv"
    mart_csv_dir = cfg.mart_dir.parent / "mart_csv"

    # Full Reload: xóa sạch đầu ra CSV cũ trước khi nạp lại từ đầu
    for target_dir in (staging_csv_dir, mart_csv_dir):
        if target_dir.exists():
            shutil.rmtree(target_dir)
        target_dir.mkdir(parents=True, exist_ok=True)

    files_loaded = 0
    rows_loaded = 0
    mart_slices: list[pd.DataFrame] = []
    batch_id = uuid.uuid4().hex[:12]

    for venue, symbol, period, ym, file_path in matched_files:
        if venue == "binance":
            raw_df = _read_binance_zip_df(file_path)
            canonical_df, mart_slice = _normalize_binance_df(raw_df, symbol, batch_id)
        else:
            raw_df = pd.read_csv(
                file_path,
                compression="gzip",
                usecols=["timestamp", "symbol", "side", "size", "price", "trdMatchID"],
            )
            canonical_df, mart_slice = _normalize_bybit_df(raw_df, symbol, batch_id)

        part_dir = staging_csv_dir / f"venue={venue}" / f"symbol={symbol}" / f"year_month={ym}"
        part_dir.mkdir(parents=True, exist_ok=True)
        canonical_df.to_csv(part_dir / f"part_{period}.csv", index=False)

        files_loaded += 1
        rows_loaded += len(canonical_df)
        mart_slices.append(mart_slice)

    _build_marts_pandas(cfg, mart_slices, mart_csv_dir)

    storage_bytes = _dir_size_bytes(staging_csv_dir) + _dir_size_bytes(mart_csv_dir)
    return {
        "files_loaded": files_loaded,
        "rows_loaded": rows_loaded,
        "storage_bytes": storage_bytes,
    }
