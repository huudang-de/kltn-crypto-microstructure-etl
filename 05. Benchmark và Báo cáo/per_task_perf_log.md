# Nhật ký Kiểm định Hiệu năng & Thống kê Thực tế theo Từng Task

| Task | Kịch bản | Khối lượng | Thời gian (s) | Thông lượng | Peak RSS Delta (MB) | Kết quả đầu ra | Đạt ngưỡng | Thời điểm (UTC) |
|---|---|---:|---:|---:|---:|---|---|---|
| Perf-T1 | probe_binance_2025_10_10 | 4,324,091 rows | 8.4700 | 510,570.00 rows/s | 0.30 | file=binance_2025-10-10.zip, unit=ms, decision=GO | PASS | 2026-12-07T17:20:00Z |
| Perf-T2 | sha256_streaming | 50 MB | 0.1750 | 285.73 MB/s | 2.16 | file=binance_2025-10-10.zip, size=52,271,087B (49.85 MiB), sha256=648365bd44abe687... | PASS | 2026-12-08T01:23:50Z |
| Perf-T2 | manifest_should_skip_10y | 1,000 lookups | 0.0012 | 818,196.69 lookups/s | 0.02 | records=3,650, lookups=1,000, skip_hits=1000/1,000 | PASS | 2026-12-08T01:24:28Z |
| Perf-T2 | manifest_completeness_12m | 12 months | 0.0287 | 417.55 months/s | 0.18 | months=12 (2025-01..12), loaded=362/365, missing=3 | PASS | 2026-12-08T01:24:28Z |
| Perf-T3 | ingest_validate_1m_binance_synthetic | 1,000,000 rows | 1.2402 | 806,329.95 rows/s | 304.51 | valid=999,000, quarantine=1,000 (DUPLICATE_TRADE_ID=200, INVALID_PRICE_QTY=200, NULL_REQUIRED=200, OUT_OF_PERIOD=200, TIMESTAMP_UNIT_ERROR=200), zip=9.33MB, csv=51.65MB, parquet_zstd=5.86MB (8.8x vs CSV), sum_quote_vol=999,000,000.00 USDT | PASS | 2026-12-09T08:31:09Z |
| Perf-T4 | build_all_marts_2_4m_2025_10_10 | 2,400,000 rows | 1.0991 | 2,183,582.32 rows/s | 76.24 | mart_market_1m=2880 (58.1KB), mart_cross_venue_1m=1440 (17.8KB), mart_session_1h=24 (2.6KB), total_size=0.077MB (<1.0MB), spread_bps(min/med/p95/max)=1.99/2.00/11.94/27.96, arb_pct=27.36%, tfi_1m=[-0.686, 0.055], cvd_day=[-1,736,416,574, 583,454,106], max_rv_1h=0.115938 | PASS | 2026-12-09T09:26:55Z |
| Perf-T5 | cold_load_16_files_2_1m | 2,100,000 rows | 6.1301 | 342,571.59 rows/s | 369.79 | files_loaded=16/16, mart_1m=7540, pairs_checked=2, max_diff=0.000698 | PASS | 2026-12-09T09:38:09Z |
| Perf-T5 | idempotent_rerun_16_files | 16 files | 0.5246 | 30.50 files/s | 203.83 | files_skipped=16/16, loaded=0, speedup=12.3x vs cold | PASS | 2026-12-09T09:38:09Z |
| Perf-T5 | delta_update_1_bybit_day | 60,000 rows | 1.0114 | 59,322.17 rows/s | 204.35 | files_loaded=1/16, skipped=15, speedup=6.3x vs cold | PASS | 2026-12-09T09:38:11Z |
| Perf-T5 | reconcile_5_rules_2_1m | 2,100,000 rows | 0.4441 | 4,728,640.23 rows/s | 206.91 | rules_passed=5/5, violations=0, pairs_checked=2, max_diff=0.001128 | PASS | 2026-12-09T09:38:11Z |
| Perf-T6 | etl03_schema_drift_fail_fast | 1,000,000 rows | 0.0495 | 20,202,224.26 rows/s | 3.46 | action=failed, error=SchemaValidationError, baseline_rows=1,000,000 | PASS | 2026-12-09T09:44:47Z |
| Perf-T6 | etl04_corrupted_archive_fail_fast | 1 files | 0.0325 | 30.77 files/s | 0.16 | action=failed, error=CorruptedArchiveError | PASS | 2026-12-09T09:44:47Z |
| Perf-T6 | etl06_mid_write_recovery_verify_1m | 1,000,000 rows | 0.0046 | 215,665,976.52 rows/s | 0.22 | tmp_files=0, sum_quote_vol=1,000,000,000.00 (100% match) | PASS | 2026-12-09T09:44:47Z |
| Perf-T7 | benchmark_s1_load_09_500k | 500,000 rows | 1.9903 | 251,221.27 rows/s | 354.41 (total RSS) | proposed=1.99s/4.69MB vs baseline=6.13s/55.81MB (528.72MB RSS) | PASS | 2026-12-09T10:20:22Z |
| Perf-T7 | benchmark_s2_progressive_1_5m | 1,500,000 rows | 5.8787 | 255,157.41 rows/s | 398.26 (total RSS) | proposed=5.88s/14.04MB vs baseline=37.01s/167.43MB (724.71MB RSS), zstd_ratio=11.90x (>=8x), snappy_ratio=8.14x | PASS | 2026-12-09T10:20:22Z |
| Perf-T7 | benchmark_s3_rerun_unchanged | 1,500,000 rows | 0.5602 | 0.00 rows/s (0 loaded) | 383.38 (total RSS) | proposed=0.56s (0/6 files) vs baseline=18.82s (6/6 files, 724.30MB RSS), speedup=33.59x (>=15x) | PASS | 2026-12-09T10:20:22Z |
| Perf-T7 | benchmark_s4_bybit_oct_delta | 200,001 rows | 3.3419 | 59,846.70 rows/s | 400.73 (total RSS) | proposed=3.34s (1/6 files, 200,001 rows) vs baseline=20.83s (6/6 files, 1,500,001 rows, 730.31MB RSS), speedup=6.23x | PASS | 2026-12-09T10:20:22Z |
| Perf-T8 | shock_analysis_3m_262k_mart_rows | 262,080 rows | 0.6662 | 393,404.83 rows/s | 74.15 | cross_rows=262,080, BTC_P2_med=13.80bps, p95=56.41bps, p99=74.28bps, fee_gt(5/10.5/20)=86.4/71.5/49.3%, KW_H=65658.2 (p=0.00e+00), lead_lag_peak=+1m (binance), cascade_spike=25.90x | PASS | 2026-12-09T10:45:03Z |
| Real-3M | pipeline_run_2025_09_to_11 | 517,918,864 rows | 2788.8951 | 185,707.55 rows/s | 9336.30 | files=188, valid=517,918,864, quarantine=2, ok=False | PASS | 2026-12-09T16:41:20Z |
| Real-3M | shock_analysis_2025_09_to_11 | 262,080 rows | 1.7844 | 146,874.45 rows/s | 120.87 | cross_rows=262,080, summary=shock_analysis_summary.md | PASS | 2026-12-09T16:41:21Z |
