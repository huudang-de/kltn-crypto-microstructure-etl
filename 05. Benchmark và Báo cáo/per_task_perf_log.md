# Nhật ký Kiểm định Hiệu năng & Thống kê Thực tế theo Từng Task

| Task | Kịch bản | Khối lượng | Thời gian (s) | Thông lượng | Peak RSS Delta (MB) | Kết quả đầu ra | Đạt ngưỡng | Thời điểm (UTC) |
|---|---|---:|---:|---:|---:|---|---|---|
| Perf-T1 | probe_binance_2025_10_10 | 4,324,091 rows | 8.4700 | 510,570.00 rows/s | 0.30 | file=binance_2025-10-10.zip, unit=ms, decision=GO | PASS | 2026-12-07T17:20:00Z |
| Perf-T2 | sha256_streaming | 50 MB | 0.1750 | 285.73 MB/s | 2.16 | file=binance_2025-10-10.zip, size=52,271,087B (49.85 MiB), sha256=648365bd44abe687... | PASS | 2026-12-08T01:23:50Z |
| Perf-T2 | manifest_should_skip_10y | 1,000 lookups | 0.0012 | 818,196.69 lookups/s | 0.02 | records=3,650, lookups=1,000, skip_hits=1000/1,000 | PASS | 2026-12-08T01:24:28Z |
| Perf-T2 | manifest_completeness_12m | 12 months | 0.0287 | 417.55 months/s | 0.18 | months=12 (2025-01..12), loaded=362/365, missing=3 | PASS | 2026-12-08T01:24:28Z |
| Perf-T3 | ingest_validate_1m_binance_synthetic | 1,000,000 rows | 1.2402 | 806,329.95 rows/s | 304.51 | valid=999,000, quarantine=1,000 (DUPLICATE_TRADE_ID=200, INVALID_PRICE_QTY=200, NULL_REQUIRED=200, OUT_OF_PERIOD=200, TIMESTAMP_UNIT_ERROR=200), zip=9.33MB, csv=51.65MB, parquet_zstd=5.86MB (8.8x vs CSV), sum_quote_vol=999,000,000.00 USDT | PASS | 2026-12-09T08:31:09Z |
| Perf-T4 | build_all_marts_2_4m_2025_10_10 | 2,400,000 rows | 1.0991 | 2,183,582.32 rows/s | 76.24 | mart_market_1m=2880 (58.1KB), mart_cross_venue_1m=1440 (17.8KB), mart_session_1h=24 (2.6KB), total_size=0.077MB (<1.0MB), spread_bps(min/med/p95/max)=1.99/2.00/11.94/27.96, arb_pct=27.36%, tfi_1m=[-0.686, 0.055], cvd_day=[-1,736,416,574, 583,454,106], max_rv_1h=0.115938 | PASS | 2026-12-09T09:26:55Z |
