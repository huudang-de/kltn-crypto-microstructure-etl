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
