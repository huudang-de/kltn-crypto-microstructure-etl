# Báo cáo Kiểm thử Tự động (Pytest Suite)

- **Thời điểm chạy (UTC):** 2026-12-09T09:44:16Z
- **Tổng số test:** 29 | **Passed:** 29 | **Failed:** 0 | **Errors:** 0 | **Skipped:** 0 | **Tổng thời gian:** 14.119s

| Test Suite | Test Name | Status | Time (s) |
|---|---|---|---:|
| test_step1_probe | test_load_config_resolves_paths_and_defaults | PASSED | 0.1320 |
| test_step1_probe | test_profile_binance_and_bybit_files_and_render_report | PASSED | 0.0230 |
| test_step2_manifest | test_checksum_verification | PASSED | 0.0250 |
| test_step2_manifest | test_compute_sha256_crosses_chunk_boundary | PASSED | 0.0280 |
| test_step2_manifest | test_manifest_skip_and_retry_rules | PASSED | 0.4290 |
| test_step2_manifest | test_bybit_october_completeness_detects_missing_days | PASSED | 1.8470 |
| test_step2_manifest | test_binance_monthly_completeness_and_run_log | PASSED | 0.1230 |
| test_step2_manifest | test_measure_perf_records_metrics_and_evaluates_gates | PASSED | 0.0950 |
| test_step3_ingest_validate | test_bybit_rounding_ms_and_extra_rpi_column | PASSED | 0.2890 |
| test_step3_ingest_validate | test_binance_headerless_and_buyer_maker_mapping | PASSED | 0.2730 |
| test_step3_ingest_validate | test_all_five_dq_quarantine_reasons | PASSED | 0.2570 |
| test_step3_ingest_validate | test_corrupted_archive_and_schema_validation_errors | PASSED | 0.5020 |
| test_step3_ingest_validate | test_atomic_fail_before_commit_cleans_temp_files | PASSED | 0.2400 |
| test_step3_ingest_validate | test_incremental_skip_and_force_reingest | PASSED | 0.4350 |
| test_step3_ingest_validate | test_build_download_plan_and_parse_file_metadata | PASSED | 0.0080 |
| test_step4_mart | test_marts_compute_exact_spread_cvd_and_windows_on_vietnamese_path | PASSED | 0.5630 |
| test_step4_mart | test_phase_event_window_and_session_boundaries | PASSED | 1.7440 |
| test_step4_mart | test_cvd_day_resets_across_utc_dates_and_dislocation_regime | PASSED | 0.7660 |
| test_step4_mart | test_realized_volatility_with_multiple_5m_buckets_and_single_bucket_fallback | PASSED | 0.3390 |
| test_step5_incremental_reconcile | test_incremental_progression_rerun_and_single_day_overwrite | PASSED | 0.8450 |
| test_step5_incremental_reconcile | test_full_mode_wipes_selected_partitions_only_and_reloads | PASSED | 0.7520 |
| test_step5_incremental_reconcile | test_reconciliation_handles_empty_and_detects_all_5_rule_violations | PASSED | 0.6220 |
| test_step5_incremental_reconcile | test_cli_main_probe_run_and_reconcile_smoke | PASSED | 1.9320 |
| test_step6_fault_injection | test_ETL01_idempotent_rerun_zero_duplicates | PASSED | 0.4080 |
| test_step6_fault_injection | test_ETL02_missing_bybit_daily_file_warns_completeness | PASSED | 0.2920 |
| test_step6_fault_injection | test_ETL03_schema_drift_renamed_column_preserves_existing_partition | PASSED | 0.4350 |
| test_step6_fault_injection | test_ETL04_corrupted_archive_isolated_from_healthy_files | PASSED | 0.3180 |
| test_step6_fault_injection | test_ETL05_microsecond_timestamp_quarantined_by_dq_rule | PASSED | 0.1720 |
| test_step6_fault_injection | test_ETL06_mid_write_failure_leaves_no_partial_partition | PASSED | 0.2250 |
