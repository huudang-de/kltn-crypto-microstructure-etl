# Khóa luận Tốt nghiệp (DA-DE01) – Hệ thống Tích hợp Dữ liệu Đa sàn & Phân tích Vi cấu trúc Thị trường Tài sản số

- **Sinh viên thực hiện:** Nguyễn Hữu Đăng – Lớp DLL14 – Khoa Kinh tế số (Học viện Chính sách và Phát triển)
- **Giảng viên hướng dẫn:** ThS. Nguyễn Sĩ Thiệu
- **Định hướng:** Data Engineering (DE) + Data Analytics (DA)

## Tổng quan kiến trúc

- **Nguồn dữ liệu công khai:** Dữ liệu khớp lệnh hợp đồng vĩnh cửu (`perpetual futures`) của cặp `BTCUSDT` và `SOLUSDT` giai đoạn `09/2025 – 11/2025` (trọng tâm giải phẫu cú sốc thanh lý **10/10/2025**) từ **Binance USDⓈ-M Futures** (`aggTrades`) và **Bybit Linear Perpetual** (`trading`).
- **Động cơ xử lý & lưu trữ:** `Python 3.11 + DuckDB + Parquet (ZSTD)` với bảng điều khiển `etl_manifest` đảm bảo tính lũy đẳng (*idempotency*), cách ly bản ghi lỗi (*quarantine*) và ghi đè nguyên tử theo phân vùng `venue/symbol/year_month`.
- **Trực quan hóa nghiệp vụ:** `Power BI Desktop` đọc trực tiếp 3 bảng Data Mart Parquet (`mart_market_1m`, `mart_cross_venue_1m`, `mart_session_1h`).

## Cấu trúc thư mục

```text
├── 01. Tài liệu và Thiết kế/   # Đề cương, Data Dictionary, Slide kiến trúc (DuckDB vs PostgreSQL)
├── 02. Pipeline ETL/           # Mã nguồn pipeline ETL, cấu hình YAML, thư mục dữ liệu (ignored)
├── 03. Kiểm thử và Đối soát/   # Ma trận Test Cases, SQL đối soát, bộ kiểm thử pytest
├── 04. Phân tích và Dashboard/ # Power BI (.pbix) và Từ điển công thức DAX
├── 05. Benchmark và Báo cáo/   # Báo cáo test, benchmark đối chứng và số liệu toàn văn
└── docs/superpowers/plans/     # Kế hoạch triển khai chi tiết 8 bước theo chuẩn TDD
```

## Cài đặt môi trường

Yêu cầu **Python 3.11+** (đã kiểm thử trên Windows PowerShell 5.1 / Python 3.13):

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r "02. Pipeline ETL/requirements.txt"
```

## Vận hành Pipeline CLI (`02. Pipeline ETL/main.py`)

Chạy từ thư mục `02. Pipeline ETL/`:

```powershell
cd "02. Pipeline ETL"

# 1. Khảo sát nhanh tệp thô và xuất báo cáo GO/NO-GO
python main.py probe --dir data/raw --out "../05. Benchmark và Báo cáo/probe_report.md"

# 2. Tải dữ liệu lịch sử công khai Binance & Bybit (09/2025 – 11/2025)
python main.py download --from 2025-09 --to 2025-11 --symbols BTCUSDT SOLUSDT

# 3. Chạy trọn luồng ETL (Ingest -> Quarantine -> Staging Parquet -> Mart Parquet -> Reconcile)
python main.py run --from 2025-09 --to 2025-11 --mode incremental --symbols BTCUSDT SOLUSDT

# 4. Chạy độc lập 5 quy tắc đối soát chất lượng dữ liệu
python main.py reconcile

# 5. Chạy benchmark đối chứng S1–S4 (DuckDB+Parquet vs Pandas+CSV)
python main.py bench --repeats 3 --symbols BTCUSDT

# 6. Chạy phân tích định lượng 3 hồi, kiểm định thống kê & lead-lag
python main.py analyze
```

## Kiểm thử & Tái lập từ môi trường trắng (`clean_rerun.ps1`)

Chạy toàn bộ bộ kiểm thử `pytest`:

```powershell
cd "02. Pipeline ETL"
pytest -v
```

Tái lập hoàn chỉnh từ môi trường ảo trắng (tạo `.venv_clean`, cài dependencies, chạy `pytest`, sinh dữ liệu demo 3 tháng, chạy `probe -> run -> reconcile -> bench -> analyze` và kiểm tra đủ 3 bảng Mart Parquet):

```powershell
powershell -ExecutionPolicy Bypass -File scripts/clean_rerun.ps1
```

Kết quả thành công sẽ kết thúc bằng dòng `CLEAN RERUN: PASS`.

## Kết nối Power BI Desktop (`Get Data -> Parquet`)

1. Mở **Power BI Desktop** -> chọn **Get Data** -> **More...** -> **Parquet**.
2. Nạp lần lượt 3 tệp Data Mart tại `02. Pipeline ETL/data/mart/`:
   - `mart_market_1m.parquet`: dữ liệu vi cấu trúc 1 phút theo từng sàn (`venue`, `symbol`, `bucket_1m`, `open_price`, `high_price`, `low_price`, `close_price`, `vwap`, `total_quote_vol`, `net_volume_delta`, `cvd_day`, `tfi_1m`, `event_window`).
   - `mart_cross_venue_1m.parquet`: dữ liệu chênh lệch liên sàn 1 phút (`bucket_1m`, `symbol`, `vwap_binance`, `vwap_bybit`, `mid_price`, `spread_bps`, `is_arbitrage_opportunity`, `is_dislocation_regime`, `phase`, `event_window`, `session`).
   - `mart_session_1h.parquet`: dữ liệu tổng hợp theo khung 1 giờ (`bucket_1h`, `symbol`, `realized_volatility`, `binance_vol_share`, `bybit_vol_share`, `avg_spread_bps`, `max_spread_bps`, `phase`, `session`).
3. **Mô hình hóa & Lưu ý hiển thị:**
   - Toàn bộ cột thời gian (`bucket_1m`, `bucket_1h`) đang ở múi giờ **UTC**; không áp dụng chuyển đổi múi giờ cục bộ trong Power Query để giữ khớp với các mốc sự kiện ngày `10/10/2025` (`14:57–20:50 UTC`, `20:50–21:30 UTC`).
   - Tạo bảng chiều `DimSymbol` (`BTCUSDT`, `SOLUSDT`) và `DimPhase` (`1_normal`, `2_shock`, `3_aftershock`) để lọc chéo đồng bộ cả 3 bảng Fact.
   - Các cột đối chiếu ngưỡng phí (`5 / 10.5 / 20 bps`) và kết quả kiểm định thống kê (`phase_summary.csv`, `oct10_windows.csv`, `hypothesis_tests.csv`, `lead_lag.csv`) được xuất sẵn tại `05. Benchmark và Báo cáo/` sau lệnh `python main.py analyze`.
