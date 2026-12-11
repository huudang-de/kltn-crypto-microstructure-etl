import os
from pathlib import Path

import duckdb

from src.config import PipelineConfig


def _sql_path(path: Path) -> str:
    """Chuẩn hóa đường dẫn sang POSIX và thoát dấu nháy đơn để an toàn trong SQL DuckDB trên Windows."""
    return path.as_posix().replace("'", "''")


def _phase_sql(ts_col: str) -> str:
    """Sinh biểu thức SQL phân loại giai đoạn thị trường (`phase`) theo mốc thời gian UTC.

    Quy ước cố định:
    - `'1_normal'`: trước 2025-10-10 00:00:00 UTC
    - `'2_shock'`: từ 2025-10-10 00:00:00 đến hết 2025-10-12 23:59:59.999 UTC
    - `'3_aftershock'`: từ 2025-10-13 00:00:00 UTC trở đi
    """
    return (
        f"CASE "
        f"WHEN {ts_col} < TIMESTAMP '2025-10-10 00:00:00' THEN '1_normal' "
        f"WHEN {ts_col} < TIMESTAMP '2025-10-13 00:00:00' THEN '2_shock' "
        f"ELSE '3_aftershock' "
        f"END"
    )


def _event_window_sql(ts_col: str) -> str:
    """Sinh biểu thức SQL gắn nhãn cửa sổ sự kiện ngày 10/10/2025 (`event_window`) theo UTC.

    - `'pre_tariff'`: 00:00–14:56 UTC ngày 2025-10-10
    - `'5h_incubation_1457_2050'`: 14:57–20:49 UTC ngày 2025-10-10
    - `'40m_cascade_2050_2130'`: 20:50–21:30 UTC ngày 2025-10-10
    - `'post_cascade'`: 21:31–23:59 UTC ngày 2025-10-10
    - `'none'`: tất cả các ngày khác
    """
    return (
        f"CASE "
        f"WHEN CAST({ts_col} AS DATE) <> DATE '2025-10-10' THEN 'none' "
        f"WHEN {ts_col} < TIMESTAMP '2025-10-10 14:57:00' THEN 'pre_tariff' "
        f"WHEN {ts_col} < TIMESTAMP '2025-10-10 20:50:00' THEN '5h_incubation_1457_2050' "
        f"WHEN {ts_col} < TIMESTAMP '2025-10-10 21:31:00' THEN '40m_cascade_2050_2130' "
        f"ELSE 'post_cascade' "
        f"END"
    )


def _session_sql(ts_col: str) -> str:
    """Sinh biểu thức SQL phân loại phiên giao dịch (`session`) theo giờ UTC.

    - `'Asia'`: 00–07 UTC
    - `'Europe'`: 08–12 UTC
    - `'US'`: 13–20 UTC
    - `'Late'`: 21–23 UTC
    """
    return (
        f"CASE "
        f"WHEN EXTRACT(HOUR FROM {ts_col}) BETWEEN 0 AND 7 THEN 'Asia' "
        f"WHEN EXTRACT(HOUR FROM {ts_col}) BETWEEN 8 AND 12 THEN 'Europe' "
        f"WHEN EXTRACT(HOUR FROM {ts_col}) BETWEEN 13 AND 20 THEN 'US' "
        f"ELSE 'Late' "
        f"END"
    )


def _atomic_copy_parquet(conn: duckdb.DuckDBPyConnection, table_name: str, dest_path: Path) -> int:
    """Ghi nguyên tử một bảng tạm DuckDB ra tệp Parquet nén ZSTD qua tệp `.tmp` và `os.replace`.

    Tại sao cần ghi qua tệp tạm: khi Power BI Desktop hoặc tiến trình phân tích đang đọc tệp
    Mart, việc ghi trực tiếp có thể gây lỗi đọc file dở dang. Ghi xong ra `.tmp` rồi `os.replace`
    đảm bảo người đọc chỉ thấy phiên bản hoàn chỉnh cũ hoặc mới.
    """
    tmp_path = dest_path.with_name(f"{dest_path.name}.tmp")
    if tmp_path.exists():
        tmp_path.unlink()

    try:
        conn.execute(
            f"COPY (SELECT * FROM {table_name}) "
            f"TO '{_sql_path(tmp_path)}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
        os.replace(tmp_path, dest_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise

    row_count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    return int(row_count)


def build_all_marts(cfg: PipelineConfig) -> dict[str, int]:
    """Tổng hợp toàn bộ dữ liệu Staging thành 3 bảng Data Mart Parquet (ZSTD) phục vụ Power BI.

    Các bảng đầu ra được ghi nguyên tử vào `cfg.mart_dir`:
    1. `mart_market_1m.parquet`: OHLCV, VWAP, TFI, CVD tích lũy trong ngày UTC theo phút/sàn/cặp.
    2. `mart_cross_venue_1m.parquet`: chênh lệch giá liên sàn (spread bps) và cờ arbitrage/dislocation
       cho những phút có cả `binance` và `bybit` cùng giao dịch (`INNER JOIN`).
    3. `mart_session_1h.parquet`: độ biến động thực hiện (`realized_volatility` từ lợi suất log 5 phút),
       tỷ trọng thanh khoản theo sàn và thống kê spread theo khung 1 giờ UTC.
    """
    staging_files = list(cfg.staging_dir.glob("venue=*/symbol=*/year_month=*/*.parquet"))
    if not staging_files:
        raise FileNotFoundError(
            f"Không tìm thấy tệp Parquet nào trong thư mục Staging: {cfg.staging_dir}"
        )

    cfg.mart_dir.mkdir(parents=True, exist_ok=True)
    staging_glob = f"{_sql_path(cfg.staging_dir)}/venue=*/symbol=*/year_month=*/*.parquet"

    conn = duckdb.connect(":memory:")
    try:
        # Khóa múi giờ UTC và giới hạn bộ nhớ DuckDB để giữ Peak RSS Delta trong ngưỡng an toàn
        conn.execute("SET TimeZone = 'UTC'")
        conn.execute("SET memory_limit = '256MB'")

        # 1. Dựng mart_market_1m: tổng hợp 1 phút theo (venue, symbol) và tính CVD reset theo ngày UTC
        conn.execute(
            f"""
            CREATE TEMP TABLE tmp_mart_market_1m AS
            WITH agg_1m AS (
                SELECT
                    time_bucket(INTERVAL '1 minute', trade_ts_utc) AS bucket_1m,
                    venue,
                    symbol,
                    arg_min(price, trade_ts_utc) AS open_price,
                    MAX(price) AS high_price,
                    MIN(price) AS low_price,
                    arg_max(price, trade_ts_utc) AS close_price,
                    SUM(quote_volume) / NULLIF(SUM(quantity), 0) AS vwap,
                    SUM(quote_volume) AS total_quote_vol,
                    SUM(CASE WHEN taker_side = 'BUY' THEN quote_volume ELSE 0.0 END) AS buy_quote_vol,
                    SUM(CASE WHEN taker_side = 'SELL' THEN quote_volume ELSE 0.0 END) AS sell_quote_vol,
                    COUNT(*) AS trade_count
                FROM read_parquet('{staging_glob}', hive_partitioning=false)
                GROUP BY 1, 2, 3
            )
            SELECT
                bucket_1m,
                venue,
                symbol,
                open_price,
                high_price,
                low_price,
                close_price,
                vwap,
                total_quote_vol,
                buy_quote_vol,
                sell_quote_vol,
                (buy_quote_vol - sell_quote_vol) AS net_volume_delta,
                SUM(buy_quote_vol - sell_quote_vol) OVER (
                    PARTITION BY venue, symbol, CAST(bucket_1m AS DATE)
                    ORDER BY bucket_1m
                ) AS cvd_day,
                COALESCE(
                    (buy_quote_vol - sell_quote_vol) / NULLIF(buy_quote_vol + sell_quote_vol, 0),
                    0.0
                ) AS tfi_1m,
                trade_count,
                {_event_window_sql("bucket_1m")} AS event_window
            FROM agg_1m
            ORDER BY bucket_1m, venue, symbol
            """
        )

        # 2. Dựng mart_cross_venue_1m: INNER JOIN 2 sàn để chỉ giữ các phút đồng bộ thanh khoản
        conn.execute(
            f"""
            CREATE TEMP TABLE tmp_mart_cross_venue_1m AS
            WITH paired AS (
                SELECT
                    b.bucket_1m,
                    b.symbol,
                    b.vwap AS vwap_binance,
                    y.vwap AS vwap_bybit,
                    (b.vwap + y.vwap) / 2.0 AS mid_price,
                    ((y.vwap - b.vwap) / NULLIF((b.vwap + y.vwap) / 2.0, 0)) * 10000.0 AS spread_bps,
                    b.event_window
                FROM tmp_mart_market_1m AS b
                INNER JOIN tmp_mart_market_1m AS y
                    ON b.bucket_1m = y.bucket_1m
                    AND b.symbol = y.symbol
                WHERE b.venue = 'binance'
                  AND y.venue = 'bybit'
            )
            SELECT
                bucket_1m,
                symbol,
                vwap_binance,
                vwap_bybit,
                mid_price,
                spread_bps,
                (ABS(spread_bps) > {float(cfg.taker_fee_bps)}) AS is_arbitrage_opportunity,
                (ABS(spread_bps) > {float(cfg.dislocation_bps)}) AS is_dislocation_regime,
                {_phase_sql("bucket_1m")} AS phase,
                event_window,
                {_session_sql("bucket_1m")} AS session
            FROM paired
            ORDER BY bucket_1m, symbol
            """
        )

        # 3. Dựng mart_session_1h: realized_volatility từ VWAP 5 phút gộp 2 sàn + tỷ trọng volume + spread 1h
        conn.execute(
            f"""
            CREATE TEMP TABLE tmp_mart_session_1h AS
            WITH vwap_5m AS (
                SELECT
                    time_bucket(INTERVAL '5 minutes', trade_ts_utc) AS bucket_5m,
                    symbol,
                    SUM(quote_volume) / NULLIF(SUM(quantity), 0) AS vwap_5m
                FROM read_parquet('{staging_glob}', hive_partitioning=false)
                GROUP BY 1, 2
            ),
            returns_5m AS (
                SELECT
                    bucket_5m,
                    symbol,
                    LN(
                        vwap_5m / NULLIF(
                            LAG(vwap_5m) OVER (PARTITION BY symbol ORDER BY bucket_5m),
                            0
                        )
                    ) AS r_5m
                FROM vwap_5m
            ),
            rv_1h AS (
                SELECT
                    time_bucket(INTERVAL '1 hour', bucket_5m) AS bucket_1h,
                    symbol,
                    COALESCE(SQRT(SUM(r_5m * r_5m)), 0.0) AS realized_volatility
                FROM returns_5m
                GROUP BY 1, 2
            ),
            vol_1h AS (
                SELECT
                    time_bucket(INTERVAL '1 hour', bucket_1m) AS bucket_1h,
                    symbol,
                    SUM(CASE WHEN venue = 'binance' THEN total_quote_vol ELSE 0.0 END) AS vol_binance,
                    SUM(CASE WHEN venue = 'bybit' THEN total_quote_vol ELSE 0.0 END) AS vol_bybit
                FROM tmp_mart_market_1m
                GROUP BY 1, 2
            ),
            spread_1h AS (
                SELECT
                    time_bucket(INTERVAL '1 hour', bucket_1m) AS bucket_1h,
                    symbol,
                    AVG(spread_bps) AS avg_spread_bps,
                    MAX(ABS(spread_bps)) AS max_spread_bps
                FROM tmp_mart_cross_venue_1m
                GROUP BY 1, 2
            )
            SELECT
                v.bucket_1h,
                v.symbol,
                COALESCE(rv.realized_volatility, 0.0) AS realized_volatility,
                COALESCE(v.vol_binance / NULLIF(v.vol_binance + v.vol_bybit, 0), 0.0) AS binance_vol_share,
                COALESCE(v.vol_bybit / NULLIF(v.vol_binance + v.vol_bybit, 0), 0.0) AS bybit_vol_share,
                s.avg_spread_bps,
                s.max_spread_bps,
                {_phase_sql("v.bucket_1h")} AS phase,
                {_session_sql("v.bucket_1h")} AS session
            FROM vol_1h AS v
            LEFT JOIN rv_1h AS rv
                ON v.bucket_1h = rv.bucket_1h
                AND v.symbol = rv.symbol
            LEFT JOIN spread_1h AS s
                ON v.bucket_1h = s.bucket_1h
                AND v.symbol = s.symbol
            ORDER BY v.bucket_1h, v.symbol
            """
        )

        n1 = _atomic_copy_parquet(conn, "tmp_mart_market_1m", cfg.mart_dir / "mart_market_1m.parquet")
        n2 = _atomic_copy_parquet(conn, "tmp_mart_cross_venue_1m", cfg.mart_dir / "mart_cross_venue_1m.parquet")
        n3 = _atomic_copy_parquet(conn, "tmp_mart_session_1h", cfg.mart_dir / "mart_session_1h.parquet")

        return {
            "mart_market_1m": n1,
            "mart_cross_venue_1m": n2,
            "mart_session_1h": n3,
        }
    finally:
        conn.close()
