"""Build the compact, browser-ready snapshot used by dashboard.html from the three marts."""
from __future__ import annotations

import json
from pathlib import Path

import duckdb


HERE = Path(__file__).resolve().parent
MART = HERE.parents[1] / "02. Pipeline ETL" / "data" / "mart"
OUT = HERE / "dashboard_data.js"


def rows(conn: duckdb.DuckDBPyConnection, sql: str) -> list[dict]:
    cur = conn.execute(sql)
    columns = [col[0] for col in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def main() -> None:
    market = (MART / "mart_market_1m.parquet").as_posix().replace("'", "''")
    cross = (MART / "mart_cross_venue_1m.parquet").as_posix().replace("'", "''")
    session = (MART / "mart_session_1h.parquet").as_posix().replace("'", "''")
    c = duckdb.connect()
    c.execute("SET TimeZone='UTC'")
    c.execute(f"CREATE VIEW market AS SELECT * FROM read_parquet('{market}')")
    c.execute(f"CREATE VIEW cross_venue AS SELECT * FROM read_parquet('{cross}')")
    c.execute(f"CREATE VIEW session_1h AS SELECT * FROM read_parquet('{session}')")
    data: dict[str, list[dict]] = {}

    data["kpis"] = rows(c, """
      WITH x AS (
        SELECT symbol, CASE WHEN grouping(phase)=1 THEN 'all' ELSE phase END phase,
          median(spread_bps) spread_median,
          quantile_cont(abs(spread_bps), .95) abs_spread_p95,
          100.0 * count(*) FILTER (WHERE is_arbitrage_opportunity) / count(*) arb_pct,
          100.0 * count(*) FILTER (WHERE is_dislocation_regime) / count(*) dislocation_pct
        FROM cross_venue GROUP BY GROUPING SETS ((symbol,phase),(symbol))
      ), m AS (
        SELECT symbol, CASE WHEN grouping(phase)=1 THEN 'all' ELSE phase END phase,
          sum(total_quote_vol) total_quote_vol, sum(buy_quote_vol) buys, sum(sell_quote_vol) sells
        FROM (
          SELECT *, CASE WHEN bucket_1m < TIMESTAMP '2025-10-10' THEN '1_normal'
               WHEN bucket_1m < TIMESTAMP '2025-10-13' THEN '2_shock' ELSE '3_aftershock' END phase
          FROM market
        ) GROUP BY GROUPING SETS ((symbol,phase),(symbol))
      ), h AS (
        SELECT symbol, CASE WHEN grouping(phase)=1 THEN 'all' ELSE phase END phase,
          avg(realized_volatility) rv_avg,
          avg(binance_vol_share) binance_share, avg(bybit_vol_share) bybit_share,
          avg(avg_spread_bps) spread_avg, max(max_spread_bps) spread_max
        FROM session_1h GROUP BY GROUPING SETS ((symbol,phase),(symbol))
      )
      SELECT x.symbol, x.phase, x.spread_median, x.abs_spread_p95, x.arb_pct, x.dislocation_pct,
        m.total_quote_vol, (m.buys-m.sells)/nullif(m.buys+m.sells,0) tfi,
        h.rv_avg, h.binance_share, h.bybit_share, h.spread_avg, h.spread_max,
        CASE WHEN (m.buys-m.sells)/nullif(m.buys+m.sells,0) < -.25
                  AND abs(x.spread_median) > 10.5 THEN 1 ELSE 0 END warning_rate
      FROM x JOIN m USING(symbol,phase) JOIN h USING(symbol,phase) ORDER BY x.symbol,x.phase
    """)
    data["hourly"] = rows(c, """
      SELECT bucket_1h::VARCHAR bucket, symbol, phase, realized_volatility,
        binance_vol_share binance_share, bybit_vol_share,
        coalesce(max_spread_bps,0) max_spread_abs
      FROM session_1h ORDER BY bucket_1h,symbol
    """)
    data["event"] = rows(c, """
      WITH e AS (
        SELECT bucket_1m, symbol, event_window, sum(total_quote_vol) volume,
          sum(net_volume_delta) delta,
          strftime(bucket_1m,'%H:%M') AS minute
        FROM market WHERE event_window <> 'none' GROUP BY bucket_1m,symbol,event_window
      )
      SELECT bucket_1m::VARCHAR bucket, symbol, event_window, minute, volume, delta net_delta,
        sum(delta) OVER (PARTITION BY symbol ORDER BY bucket_1m ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) cvd
      FROM e ORDER BY bucket_1m,symbol
    """)
    data["spreads"] = rows(c, """
      SELECT bucket_1m::VARCHAR bucket, symbol, phase, spread_bps spread
      FROM (
        SELECT *, row_number() OVER (PARTITION BY symbol ORDER BY bucket_1m) rn FROM cross_venue
      ) WHERE rn % 30 = 1 ORDER BY bucket_1m,symbol
    """)
    data["sessions"] = rows(c, """
      SELECT symbol, phase, session,
        100.0 * count(*) FILTER (WHERE is_arbitrage_opportunity) / count(*) arb_pct,
        100.0 * count(*) FILTER (WHERE is_dislocation_regime) / count(*) dislocation_pct
      FROM cross_venue GROUP BY symbol,phase,session ORDER BY symbol,phase,session
    """)
    data["liquidity"] = rows(c, """
      SELECT symbol, phase, avg(binance_vol_share) binance_share,
        avg(bybit_vol_share) bybit_share, avg(realized_volatility) rv_avg,
        avg(avg_spread_bps) spread_avg, max(max_spread_bps) spread_max
      FROM session_1h GROUP BY symbol,phase ORDER BY symbol,phase
    """)
    c.close()
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"), default=str)
    OUT.write_text("window.DASHBOARD_DATA=" + payload + ";\n", encoding="utf-8")
    print(f"Wrote {OUT.name}: {OUT.stat().st_size:,} bytes")


if __name__ == "__main__":
    main()
