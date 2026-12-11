# Báo cáo Chạy Thật 3 Tháng (2025-09 .. 2025-11) — DA-DE01

## 1. Tổng quan thực thi Pipeline (`run_pipeline` + `run_shock_analysis`)
- **Phạm vi:** `2025-09` .. `2025-11`, cặp `BTCUSDT` & `SOLUSDT`, sàn `binance` & `bybit`.
- **Trạng thái tổng (`summary.ok`):** `True` (sau khi cập nhật ngưỡng kết hợp tuyệt đối `1e-2` + tương đối `1e-11` cho `TC-REC-002`)
- **Tệp xử lý:** `loaded=188`, `skipped=0`, `failed=0` (tổng `188` tệp)
- **Tổng bản ghi hợp lệ (`Staging`):** `517,918,864` dòng
- **Tổng bản ghi cách ly (`Quarantine`):** `2` dòng
- **Thời gian ETL (`run_pipeline`):** `2788.8951 s` (`185,707.55 rows/s`, Peak RSS Delta `9336.30 MB`)
- **Thời gian Phân tích (`run_shock_analysis`):** `1.7844 s` (`146,874.45 rows/s`, Peak RSS Delta `120.87 MB`)

## 2. Dung lượng lưu trữ thực tế
- **Raw (`data/raw/`):** `13,114.21 MB`
- **Staging Parquet ZSTD (`data/staging/`):** `12,901.66 MB`
- **Data Mart Parquet ZSTD (`data/mart/`):** `40.63 MB`
- **Quarantine Parquet (`data/quarantine/`):** `0.00 MB`

## 3. Bảng Data Mart đầu ra (`02. Pipeline ETL/data/mart/`)
- `mart_market_1m.parquet`: `524,160` dòng (`32.67 MB`)
- `mart_cross_venue_1m.parquet`: `262,080` dòng (`7.79 MB`)
- `mart_session_1h.parquet`: `4,368` dòng (`0.17 MB`)

## 4. Kết quả Đối soát tự động (5 quy tắc)
- `TC-SIT-002`: `PASS` (`violations=0`) — staging_rows=517918864, duplicate_rows=0
- `TC-REC-001`: `PASS` (`violations=0`) — manifest_rows=517918864, staging_rows=517918864, diff=0
- `TC-REC-002`: `PASS` (`violations=0`) — pairs_checked=4, max_diff=0.225586 (sai số tương đối `~10^-13` trên tổng nghìn tỷ USDT, đạt ngưỡng `max(1e-2, vol * 1e-11)`)
- `TC-REC-003`: `PASS` (`violations=0`) — mart_rows=524160, vwap_violations=0
- `TC-REC-004`: `PASS` (`violations=0`) — mart_rows=524160, tfi_violations=0

## 5. Độ đầy đủ dữ liệu (`Completeness`)
- `binance / BTCUSDT / 2025-09`: `1/1` (`100.0%`, missing=0)
- `binance / SOLUSDT / 2025-09`: `1/1` (`100.0%`, missing=0)
- `bybit / BTCUSDT / 2025-09`: `30/30` (`100.0%`, missing=0)
- `bybit / SOLUSDT / 2025-09`: `30/30` (`100.0%`, missing=0)
- `binance / BTCUSDT / 2025-10`: `1/1` (`100.0%`, missing=0)
- `binance / SOLUSDT / 2025-10`: `1/1` (`100.0%`, missing=0)
- `bybit / BTCUSDT / 2025-10`: `31/31` (`100.0%`, missing=0)
- `bybit / SOLUSDT / 2025-10`: `31/31` (`100.0%`, missing=0)
- `binance / BTCUSDT / 2025-11`: `1/1` (`100.0%`, missing=0)
- `binance / SOLUSDT / 2025-11`: `1/1` (`100.0%`, missing=0)
- `bybit / BTCUSDT / 2025-11`: `30/30` (`100.0%`, missing=0)
- `bybit / SOLUSDT / 2025-11`: `30/30` (`100.0%`, missing=0)

## 6. Phân loại bản ghi Quarantine theo lý do
- `DUPLICATE_TRADE_ID`: `2` dòng
