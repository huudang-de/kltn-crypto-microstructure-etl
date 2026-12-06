-- ============================================================================
-- BỘ TRUY VẤN KIỂM THỬ TỰ ĐỘNG & ĐỐI SOÁT DỮ LIỆU (DUCKDB SQL)
-- Đề tài: Pipeline Dữ liệu Tăng dần Đa sàn (Binance & Bybit)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. TC-SIT-002: Kiểm tra dữ liệu trùng lặp khóa chính trên tầng Staging
-- Kết quả kỳ vọng: 0 dòng trả về (Không có trùng lặp)
-- ----------------------------------------------------------------------------
SELECT 
    venue, symbol, trade_id, COUNT(*) AS duplicate_count
FROM read_parquet('d:/Đại học/KHÓA LUẬN TỐT NGHIỆP/Dự án/02. Pipeline ETL/data/staging/*/*/*/*.parquet')
GROUP BY venue, symbol, trade_id
HAVING COUNT(*) > 1;

-- ----------------------------------------------------------------------------
-- 2. TC-SIT-003: Kiểm tra tính hợp lệ của giá và khối lượng (Range Check)
-- Kết quả kỳ vọng: total_invalid = 0
-- ----------------------------------------------------------------------------
SELECT 
    COUNT(*) AS total_invalid
FROM read_parquet('d:/Đại học/KHÓA LUẬN TỐT NGHIỆP/Dự án/02. Pipeline ETL/data/staging/*/*/*/*.parquet')
WHERE price <= 0 OR quantity <= 0 OR quote_volume <= 0;

-- ----------------------------------------------------------------------------
-- 3. TC-REC-002: Đối soát tổng giá trị giao dịch giữa Staging và Mart 1 phút
-- Kết quả kỳ vọng: abs_diff <= 0.01 (Trùng khớp tổng tiền USDT)
-- ----------------------------------------------------------------------------
WITH staging_sum AS (
    SELECT 
        venue, symbol, 
        SUM(quote_volume) AS total_val_staging
    FROM read_parquet('d:/Đại học/KHÓA LUẬN TỐT NGHIỆP/Dự án/02. Pipeline ETL/data/staging/*/*/*/*.parquet')
    GROUP BY venue, symbol
),
mart_sum AS (
    SELECT 
        venue, symbol, 
        SUM(total_quote_vol) AS total_val_mart
    FROM read_parquet('d:/Đại học/KHÓA LUẬN TỐT NGHIỆP/Dự án/02. Pipeline ETL/data/mart/mart_market_1m.parquet')
    GROUP BY venue, symbol
)
SELECT 
    s.venue, s.symbol,
    s.total_val_staging,
    m.total_val_mart,
    ABS(s.total_val_staging - m.total_val_mart) AS abs_diff
FROM staging_sum s
JOIN mart_sum m ON s.venue = m.venue AND s.symbol = m.symbol;

-- ----------------------------------------------------------------------------
-- 4. TC-REC-003: Kiểm tra tính logic của VWAP (Low <= VWAP <= High)
-- Kết quả kỳ vọng: total_violations = 0
-- ----------------------------------------------------------------------------
SELECT 
    COUNT(*) AS total_violations
FROM read_parquet('d:/Đại học/KHÓA LUẬN TỐT NGHIỆP/Dự án/02. Pipeline ETL/data/mart/mart_market_1m.parquet')
WHERE vwap < low_price OR vwap > high_price;

-- ----------------------------------------------------------------------------
-- 5. TC-REC-006: Truy vấn tính các KPI chính đối chiếu với Power BI
-- Dùng để paste kết quả vào phụ lục báo cáo UAT
-- ----------------------------------------------------------------------------
SELECT 
    symbol,
    phase,
    COUNT(*) AS total_minutes,
    ROUND(AVG(spread_bps), 3) AS avg_spread_bps,
    ROUND(MEDIAN(spread_bps), 3) AS median_spread_bps,
    ROUND(QUANTILE_CONT(spread_bps, 0.95), 3) AS p95_spread_bps,
    ROUND(QUANTILE_CONT(spread_bps, 0.99), 3) AS p99_spread_bps,
    ROUND(SUM(CASE WHEN is_arbitrage_opportunity THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS pct_arbitrage_opp
FROM read_parquet('d:/Đại học/KHÓA LUẬN TỐT NGHIỆP/Dự án/02. Pipeline ETL/data/mart/mart_cross_venue_1m.parquet')
GROUP BY symbol, phase
ORDER BY symbol, phase;

-- ----------------------------------------------------------------------------
-- 6. TC-REC-007: Giải phẫu 3 khung giờ ngày cú sốc 10/10/2025 (Kaiko Timeline)
-- Đối chiếu: (1) Trước tin thuế 14:57 UTC, (2) 5 tiếng âm ỉ 14:57-20:50 UTC,
--            (3) 40 phút hố đen thanh khoản 20:50-21:30 UTC (đỉnh 21:15 UTC)
-- ----------------------------------------------------------------------------
SELECT
    venue,
    symbol,
    CASE
        WHEN bucket_1m < TIMESTAMP '2025-10-10 14:57:00' THEN '1_Pre_Tariff (00:00-14:56)'
        WHEN bucket_1m < TIMESTAMP '2025-10-10 20:50:00' THEN '2_Incubation_5h (14:57-20:49)'
        WHEN bucket_1m <= TIMESTAMP '2025-10-10 21:30:00' THEN '3_Cascade_40m (20:50-21:30)'
        ELSE '4_Post_Cascade (21:31-23:59)'
    END AS shock_window,
    COUNT(*) AS minutes_cnt,
    ROUND(SUM(total_quote_vol) / 1e6, 2) AS total_vol_musd,
    ROUND(SUM(buy_quote_vol - sell_quote_vol) / 1e6, 2) AS net_cvd_musd,
    ROUND((SUM(buy_quote_vol) - SUM(sell_quote_vol)) / NULLIF(SUM(total_quote_vol), 0), 4) AS window_tfi,
    ROUND(MIN(low_price), 2) AS min_price,
    ROUND(MAX(high_price), 2) AS max_price
FROM read_parquet('d:/Đại học/KHÓA LUẬN TỐT NGHIỆP/Dự án/02. Pipeline ETL/data/mart/mart_market_1m.parquet')
WHERE bucket_1m >= TIMESTAMP '2025-10-10 00:00:00'
  AND bucket_1m < TIMESTAMP '2025-10-11 00:00:00'
GROUP BY venue, symbol, shock_window
ORDER BY venue, symbol, shock_window;

