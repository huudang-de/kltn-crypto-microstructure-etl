from dataclasses import dataclass
import math
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from scipy import stats

from src.config import PipelineConfig


@dataclass(frozen=True)
class ShockAnalysisOutputs:
    """Tập hợp đường dẫn các bảng CSV và báo cáo Markdown đầu ra của Bước 8."""

    phase_summary_csv: Path
    oct10_windows_csv: Path
    hypothesis_tests_csv: Path
    lead_lag_csv: Path
    markdown_summary: Path


def _sql_path(path: Path) -> str:
    """Chuẩn hóa đường dẫn sang dạng POSIX và thoát dấu nháy đơn để an toàn trong DuckDB SQL trên Windows."""
    return path.as_posix().replace("'", "''")


def _phase_sql(ts_col: str) -> str:
    """Sinh biểu thức SQL gắn nhãn 3 hồi theo mốc thời gian UTC cố định."""
    return (
        f"CASE "
        f"WHEN {ts_col} < TIMESTAMP '2025-10-10 00:00:00' THEN '1_normal' "
        f"WHEN {ts_col} < TIMESTAMP '2025-10-13 00:00:00' THEN '2_shock' "
        f"ELSE '3_aftershock' "
        f"END"
    )


def _safe_kruskal(groups: list[np.ndarray]) -> tuple[float, float]:
    """Chạy kiểm định Kruskal-Wallis an toàn trước các nhóm rỗng hoặc hằng số."""
    non_empty = [g for g in groups if len(g) > 0]
    if len(non_empty) < 2:
        return 0.0, 1.0
    combined = np.concatenate(non_empty)
    if np.all(combined == combined[0]):
        return 0.0, 1.0
    stat, pval = stats.kruskal(*non_empty)
    if math.isnan(stat) or math.isnan(pval):
        return 0.0, 1.0
    return float(stat), float(pval)


def _safe_mannwhitney(g1: np.ndarray, g2: np.ndarray) -> tuple[float, float]:
    """Chạy kiểm định Mann-Whitney U hai phía an toàn trước nhóm rỗng hoặc hằng số."""
    if len(g1) == 0 or len(g2) == 0:
        return 0.0, 1.0
    combined = np.concatenate([g1, g2])
    if np.all(combined == combined[0]):
        return 0.0, 1.0
    stat, pval = stats.mannwhitneyu(g1, g2, alternative="two-sided")
    if math.isnan(stat) or math.isnan(pval):
        return 0.0, 1.0
    return float(stat), float(pval)


def _compute_phase_summary(
    conn: duckdb.DuckDBPyConnection,
    market_sql: str,
    cross_sql: str,
    session_sql: str,
) -> pd.DataFrame:
    """Tổng hợp chỉ số spread, RV, TFI và tỷ lệ vượt 3 ngưỡng phí theo `(symbol, phase)`."""
    df_cross_phase = conn.execute(
        f"""
        SELECT
            symbol,
            phase,
            COUNT(*)::BIGINT AS n_minutes,
            AVG(spread_bps) AS mean_spread_bps,
            QUANTILE_CONT(spread_bps, 0.50) AS median_spread_bps,
            QUANTILE_CONT(spread_bps, 0.95) AS p95_spread_bps,
            QUANTILE_CONT(spread_bps, 0.99) AS p99_spread_bps,
            AVG(ABS(spread_bps)) AS mean_abs_spread_bps,
            QUANTILE_CONT(ABS(spread_bps), 0.50) AS median_abs_spread_bps,
            QUANTILE_CONT(ABS(spread_bps), 0.95) AS p95_abs_spread_bps,
            QUANTILE_CONT(ABS(spread_bps), 0.99) AS p99_abs_spread_bps,
            100.0 * AVG(CASE WHEN ABS(spread_bps) > 5.0 THEN 1.0 ELSE 0.0 END) AS pct_above_5bps,
            100.0 * AVG(CASE WHEN ABS(spread_bps) > 10.5 THEN 1.0 ELSE 0.0 END) AS pct_above_10_5bps,
            100.0 * AVG(CASE WHEN ABS(spread_bps) > 20.0 THEN 1.0 ELSE 0.0 END) AS pct_above_20bps
        FROM read_parquet('{cross_sql}')
        GROUP BY symbol, phase
        """
    ).df()

    df_rv_phase = conn.execute(
        f"""
        SELECT
            symbol,
            phase,
            AVG(realized_volatility) AS mean_rv,
            QUANTILE_CONT(realized_volatility, 0.50) AS median_rv
        FROM read_parquet('{session_sql}')
        GROUP BY symbol, phase
        """
    ).df()

    df_tfi_phase = conn.execute(
        f"""
        SELECT
            symbol,
            {_phase_sql("bucket_1m")} AS phase,
            AVG(tfi_1m) AS mean_tfi,
            QUANTILE_CONT(tfi_1m, 0.50) AS median_tfi
        FROM read_parquet('{market_sql}')
        GROUP BY symbol, phase
        """
    ).df()

    merged = (
        df_cross_phase.merge(df_rv_phase, on=["symbol", "phase"], how="left")
        .merge(df_tfi_phase, on=["symbol", "phase"], how="left")
        .sort_values(["symbol", "phase"], kind="mergesort")
        .reset_index(drop=True)
    )
    return merged


def _compute_oct10_windows(
    conn: duckdb.DuckDBPyConnection,
    market_sql: str,
    cross_sql: str,
) -> pd.DataFrame:
    """Giải phẫu 4 khung giờ ngày 2025-10-10 và tính Volume Spike Ratio so với trung vị Hồi 1."""
    df_win_vol = conn.execute(
        f"""
        WITH per_min_vol AS (
            SELECT
                bucket_1m,
                symbol,
                event_window,
                SUM(total_quote_vol) AS min_quote_vol,
                AVG(tfi_1m) AS min_tfi
            FROM read_parquet('{market_sql}')
            WHERE event_window <> 'none'
            GROUP BY bucket_1m, symbol, event_window
        ),
        phase1_baseline AS (
            SELECT
                symbol,
                QUANTILE_CONT(min_quote_vol, 0.50) AS baseline_median_vol
            FROM (
                SELECT
                    bucket_1m,
                    symbol,
                    SUM(total_quote_vol) AS min_quote_vol
                FROM read_parquet('{market_sql}')
                WHERE bucket_1m < TIMESTAMP '2025-10-10 00:00:00'
                GROUP BY bucket_1m, symbol
            )
            GROUP BY symbol
        )
        SELECT
            w.symbol,
            w.event_window,
            SUM(w.min_quote_vol) AS total_quote_vol,
            QUANTILE_CONT(w.min_quote_vol, 0.50) AS median_vol_per_min,
            COALESCE(
                QUANTILE_CONT(w.min_quote_vol, 0.50) / NULLIF(b.baseline_median_vol, 0.0),
                0.0
            ) AS volume_spike_ratio,
            AVG(w.min_tfi) AS mean_tfi
        FROM per_min_vol AS w
        LEFT JOIN phase1_baseline AS b
            ON w.symbol = b.symbol
        GROUP BY w.symbol, w.event_window, b.baseline_median_vol
        """
    ).df()

    df_win_spread = conn.execute(
        f"""
        SELECT
            symbol,
            event_window,
            COUNT(*)::BIGINT AS n_minutes,
            QUANTILE_CONT(ABS(spread_bps), 0.50) AS median_abs_spread_bps,
            QUANTILE_CONT(ABS(spread_bps), 0.95) AS p95_abs_spread_bps,
            100.0 * AVG(CASE WHEN ABS(spread_bps) > 10.5 THEN 1.0 ELSE 0.0 END) AS pct_above_10_5bps
        FROM read_parquet('{cross_sql}')
        WHERE event_window <> 'none'
        GROUP BY symbol, event_window
        """
    ).df()

    order_map = {
        "pre_tariff": 1,
        "5h_incubation_1457_2050": 2,
        "40m_cascade_2050_2130": 3,
        "post_cascade": 4,
    }
    merged = df_win_vol.merge(df_win_spread, on=["symbol", "event_window"], how="outer")
    merged["_win_order"] = merged["event_window"].map(order_map).fillna(99)
    merged = (
        merged.sort_values(["symbol", "_win_order"], kind="mergesort")
        .drop(columns=["_win_order"])
        .reset_index(drop=True)
    )
    return merged


def _compute_hypothesis_tests(
    conn: duckdb.DuckDBPyConnection,
    cross_sql: str,
    session_sql: str,
) -> pd.DataFrame:
    """Chạy kiểm định phi tham số Kruskal-Wallis (3 hồi) và Mann-Whitney U (Hồi 2 vs Hồi 1)."""
    df_spread = conn.execute(
        f"SELECT symbol, phase, ABS(spread_bps) AS val FROM read_parquet('{cross_sql}')"
    ).df()
    df_rv = conn.execute(
        f"SELECT symbol, phase, realized_volatility AS val FROM read_parquet('{session_sql}')"
    ).df()

    rows: list[dict[str, object]] = []
    phase_order = ("1_normal", "2_shock", "3_aftershock")

    for metric_name, df_src in (("abs_spread_bps", df_spread), ("realized_volatility", df_rv)):
        for symbol, sub in df_src.groupby("symbol", sort=True):
            groups_map = {
                ph: sub.loc[sub["phase"] == ph, "val"].dropna().to_numpy(dtype=float)
                for ph in phase_order
            }
            kw_stat, kw_p = _safe_kruskal([groups_map[ph] for ph in phase_order])
            rows.append(
                {
                    "symbol": symbol,
                    "metric": metric_name,
                    "test_name": "kruskal_wallis_3_phases",
                    "statistic": kw_stat,
                    "p_value": kw_p,
                    "significant_0_01": bool(kw_p < 0.01),
                }
            )

            mw_stat, mw_p = _safe_mannwhitney(groups_map["2_shock"], groups_map["1_normal"])
            rows.append(
                {
                    "symbol": symbol,
                    "metric": metric_name,
                    "test_name": "mann_whitney_u_shock_vs_normal",
                    "statistic": mw_stat,
                    "p_value": mw_p,
                    "significant_0_01": bool(mw_p < 0.01),
                }
            )

    return pd.DataFrame(rows)


def _compute_lead_lag(
    conn: duckdb.DuckDBPyConnection,
    cross_sql: str,
) -> pd.DataFrame:
    """Tính tương quan chéo lợi suất log 1 phút giữa Binance và Bybit trong Hồi 2 với lag k ∈ [-5, +5].

    Quy ước dấu:
    - Tính `corr(r_binance[t], r_bybit[t + lag])` thông qua `s_bz.corr(s_by.shift(-lag))`.
    - `lag > 0` đạt cực đại nghĩa là Binance dẫn giá trước Bybit `lag` phút.
    - `lag < 0` đạt cực đại nghĩa là Bybit dẫn giá trước Binance.
    """
    df_p2 = conn.execute(
        f"""
        SELECT bucket_1m, symbol, vwap_binance, vwap_bybit
        FROM read_parquet('{cross_sql}')
        WHERE phase = '2_shock'
        ORDER BY symbol, bucket_1m
        """
    ).df()

    rows: list[dict[str, object]] = []
    for symbol, sub in df_p2.groupby("symbol", sort=True):
        sub = sub.sort_values("bucket_1m").reset_index(drop=True)
        # Chỉ giữ các bước 1 phút liên tiếp hợp lệ để tránh nhiễu lợi suất qua khoảng trống thanh khoản
        is_consec = sub["bucket_1m"].diff() == pd.Timedelta(minutes=1)
        valid_bz = (sub["vwap_binance"] > 0) & (sub["vwap_binance"].shift(1) > 0) & is_consec
        valid_by = (sub["vwap_bybit"] > 0) & (sub["vwap_bybit"].shift(1) > 0) & is_consec

        r_bz = np.where(valid_bz, np.log(sub["vwap_binance"] / sub["vwap_binance"].shift(1)), np.nan)
        r_by = np.where(valid_by, np.log(sub["vwap_bybit"] / sub["vwap_bybit"].shift(1)), np.nan)
        s_bz = pd.Series(r_bz)
        s_by = pd.Series(r_by)

        sym_rows: list[dict[str, object]] = []
        for lag in range(-5, 6):
            shifted_by = s_by.shift(-lag)
            pair_valid = s_bz.notna() & shifted_by.notna()
            if int(pair_valid.sum()) >= 3 and s_bz[pair_valid].std() > 0 and shifted_by[pair_valid].std() > 0:
                c = float(s_bz[pair_valid].corr(shifted_by[pair_valid]))
            else:
                c = 0.0
            if math.isnan(c):
                c = 0.0
            sym_rows.append({"symbol": symbol, "lag": lag, "corr": c})

        # Xác định độ trễ có |corr| lớn nhất cho từng cặp giao dịch
        peak_item = max(sym_rows, key=lambda r: abs(float(r["corr"])))
        peak_lag = int(peak_item["lag"])
        if peak_lag > 0:
            leader = "binance"
        elif peak_lag < 0:
            leader = "bybit"
        else:
            leader = "simultaneous"

        for item in sym_rows:
            item["is_peak"] = bool(int(item["lag"]) == peak_lag)
            item["leader"] = leader
            rows.append(item)

    return pd.DataFrame(rows)


def _render_markdown_summary(
    phase_df: pd.DataFrame,
    oct10_df: pd.DataFrame,
    ht_df: pd.DataFrame,
    ll_df: pd.DataFrame,
) -> str:
    """Kết xuất báo cáo Markdown tổng hợp số liệu phục vụ Chương Kết quả và đối chiếu Power BI."""
    lines: list[str] = [
        "# Báo cáo Phân tích Định lượng Cú sốc Thanh lý 3 Hồi (DA-DE01)",
        "",
        "## 1. Tổng hợp Biến động & Độ nhạy Ngưỡng Phí theo 3 Hồi",
        "",
        "| Symbol | Phase | N (phút) | Mean Spread (bps) | Median Spread (bps) | P95 Spread (bps) | P99 Spread (bps) | >5 bps (%) | >10.5 bps (%) | >20 bps (%) | Mean RV | Mean TFI |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]

    for _, r in phase_df.iterrows():
        lines.append(
            f"| {r['symbol']} | {r['phase']} | {int(r['n_minutes']):,} "
            f"| {r['mean_spread_bps']:.4f} | {r['median_spread_bps']:.4f} "
            f"| {r['p95_spread_bps']:.4f} | {r['p99_spread_bps']:.4f} "
            f"| {r['pct_above_5bps']:.2f}% | {r['pct_above_10_5bps']:.2f}% | {r['pct_above_20bps']:.2f}% "
            f"| {r.get('mean_rv', 0.0):.6f} | {r.get('mean_tfi', 0.0):.4f} |"
        )

    lines.extend(
        [
            "",
            "## 2. Giải phẫu 4 Khung giờ Ngày 10/10/2025 (UTC)",
            "",
            "| Symbol | Khung giờ | N (phút) | Tổng KL (USDT) | Trung vị KL/phút | Volume Spike Ratio | Trung vị |Spread| (bps) | P95 |Spread| (bps) | >10.5 bps (%) | Mean TFI |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )

    for _, r in oct10_df.iterrows():
        n_min = 0 if pd.isna(r.get("n_minutes")) else int(r["n_minutes"])
        lines.append(
            f"| {r['symbol']} | {r['event_window']} | {n_min:,} "
            f"| {r.get('total_quote_vol', 0.0):,.2f} | {r.get('median_vol_per_min', 0.0):,.2f} "
            f"| {r.get('volume_spike_ratio', 0.0):.2f}x "
            f"| {r.get('median_abs_spread_bps', 0.0):.4f} | {r.get('p95_abs_spread_bps', 0.0):.4f} "
            f"| {r.get('pct_above_10_5bps', 0.0):.2f}% | {r.get('mean_tfi', 0.0):.4f} |"
        )

    lines.extend(
        [
            "",
            "## 3. Kiểm định Thống kê Phi tham số (Kruskal-Wallis & Mann-Whitney U)",
            "",
            "| Symbol | Chỉ số | Kiểm định | Statistic | p-value | Có ý nghĩa (α=0.01) |",
            "|---|---|---|---:|---:|:---:|",
        ]
    )

    for _, r in ht_df.iterrows():
        sig = "YES" if bool(r["significant_0_01"]) else "NO"
        lines.append(
            f"| {r['symbol']} | {r['metric']} | {r['test_name']} "
            f"| {r['statistic']:.4f} | {r['p_value']:.3e} | {sig} |"
        )

    lines.extend(
        [
            "",
            "## 4. Phân tích Dẫn giá Liên sàn (Cross-Correlation Lead-Lag trong Hồi 2)",
            "",
            "| Symbol | Peak Lag (phút) | Max Corr | Sàn dẫn giá (Leader) |",
            "|---|---:|---:|---|",
        ]
    )

    if not ll_df.empty:
        peaks = ll_df[ll_df["is_peak"]]
        for _, r in peaks.iterrows():
            lines.append(
                f"| {r['symbol']} | {int(r['lag']):+d} | {r['corr']:.4f} | {r['leader']} |"
            )

    lines.append("")
    return "\n".join(lines)


def run_shock_analysis(cfg: PipelineConfig, out_dir: Path) -> ShockAnalysisOutputs:
    """Thực thi toàn bộ phân tích định lượng 3 hồi từ 3 bảng Data Mart Parquet.

    Tại sao đọc trực tiếp từ `cfg.mart_dir` bằng DuckDB:
    - Toàn bộ tính toán tổng hợp (`QUANTILE_CONT`, `AVG`, lọc ngưỡng phí) được đẩy xuống tầng DuckDB C++
      nên xử lý hàng trăm nghìn dòng Mart chỉ mất dưới 1 giây và giữ mức tiêu thụ RAM thấp.
    """
    market_pq = cfg.mart_dir / "mart_market_1m.parquet"
    cross_pq = cfg.mart_dir / "mart_cross_venue_1m.parquet"
    session_pq = cfg.mart_dir / "mart_session_1h.parquet"

    for p in (market_pq, cross_pq, session_pq):
        if not p.is_file():
            raise FileNotFoundError(f"Thiếu tệp Data Mart bắt buộc cho phân tích: {p}")

    out_dir.mkdir(parents=True, exist_ok=True)
    market_sql = _sql_path(market_pq)
    cross_sql = _sql_path(cross_pq)
    session_sql = _sql_path(session_pq)

    conn = duckdb.connect(":memory:")
    try:
        # Khóa múi giờ UTC và giới hạn RAM để đồng bộ với chuẩn vận hành của pipeline
        conn.execute("SET TimeZone = 'UTC'")
        conn.execute("SET memory_limit = '256MB'")

        phase_df = _compute_phase_summary(conn, market_sql, cross_sql, session_sql)
        oct10_df = _compute_oct10_windows(conn, market_sql, cross_sql)
        ht_df = _compute_hypothesis_tests(conn, cross_sql, session_sql)
        ll_df = _compute_lead_lag(conn, cross_sql)
    finally:
        conn.close()

    phase_csv = out_dir / "phase_summary.csv"
    oct10_csv = out_dir / "oct10_windows.csv"
    ht_csv = out_dir / "hypothesis_tests.csv"
    ll_csv = out_dir / "lead_lag.csv"
    md_path = out_dir / "shock_analysis_summary.md"

    phase_df.to_csv(phase_csv, index=False)
    oct10_df.to_csv(oct10_csv, index=False)
    ht_df.to_csv(ht_csv, index=False)
    ll_df.to_csv(ll_csv, index=False)
    md_path.write_text(_render_markdown_summary(phase_df, oct10_df, ht_df, ll_df), encoding="utf-8")

    return ShockAnalysisOutputs(
        phase_summary_csv=phase_csv,
        oct10_windows_csv=oct10_csv,
        hypothesis_tests_csv=ht_csv,
        lead_lag_csv=ll_csv,
        markdown_summary=md_path,
    )
