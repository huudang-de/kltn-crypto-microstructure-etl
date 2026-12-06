# TỪ ĐIỂN DỮ LIỆU CHUẨN HÓA (CANONICAL DATA DICTIONARY)
## Đề tài: Pipeline Dữ liệu Tăng dần Đa sàn (Binance & Bybit) — Khóa luận tốt nghiệp

---

### 1. BẢNG DỮ LIỆU STAGING: `staging_trades`
- **Mô tả:** Chứa dữ liệu giao dịch khớp lệnh sau khi đã làm sạch, validate và chuẩn hóa từ Binance (aggTrades) và Bybit (linear perpetual trading).
- **Hạt dữ liệu (Grain):** 1 dòng = 1 giao dịch khớp lệnh (hoặc 1 aggregated trade).
- **Định dạng lưu trữ:** Parquet nén ZSTD, phân vùng theo: `venue={binance|bybit}/symbol={BTCUSDT|SOLUSDT}/year_month={YYYY-MM}/`.

| Tên trường | Kiểu dữ liệu | Cho phép NULL? | Nguồn Binance (aggTrades) | Nguồn Bybit (trading) | Quy tắc chuẩn hóa & Ý nghĩa kinh doanh |
|---|---|---|---|---|---|
| `venue` | VARCHAR(10) | Không | Gắn hằng số `'binance'` | Gắn hằng số `'bybit'` | Định danh sàn giao dịch |
| `market_type` | VARCHAR(20) | Không | Gắn `'perp_usdt'` | Gắn `'perp_usdt'` | Chuẩn hóa cùng loại hợp đồng vĩnh cửu |
| `symbol` | VARCHAR(20) | Không | Từ tên file (`BTCUSDT`, `SOLUSDT`) | Cột `symbol` | Cặp giao dịch chuẩn (chữ in hoa) |
| `trade_id` | VARCHAR(100) | Không | `agg_trade_id` | `trdMatchID` | Khóa duy nhất chống trùng lặp `(venue, symbol, trade_id)` |
| `trade_ts_utc` | TIMESTAMP_MS | Không | `transact_time` (mili giây) | `timestamp` * 1000 | Chuẩn hóa đồng nhất về UTC mili giây |
| `trade_date` | DATE | Không | Trích xuất từ `trade_ts_utc` | Trích xuất từ `trade_ts_utc` | Ngày giao dịch (phục vụ đối soát theo ngày) |
| `price` | DOUBLE | Không | `price` | `price` | Giá khớp lệnh (kiểm tra `> 0`) |
| `quantity` | DOUBLE | Không | `quantity` | `size` | Khối lượng khớp lệnh tính theo coin (`> 0`) |
| `quote_volume` | DOUBLE | Không | `price * quantity` | `price * size` (đối chiếu `foreignNotional`) | Giá trị giao dịch tính theo USDT |
| `taker_side` | VARCHAR(4) | Không | `is_buyer_maker`: True -> `'SELL'`, False -> `'BUY'` | `side`: `'Buy'` -> `'BUY'`, `'Sell'` -> `'SELL'` | Phía chủ động khớp lệnh (Taker) |
| `ingest_batch_id`| VARCHAR(64) | Không | Tự động sinh `UUID` / `timestamp` | Tự động sinh `UUID` / `timestamp` | Truy vết batch nạp dữ liệu |

---

### 2. BẢNG QUẢN LÝ SIÊU DỮ LIỆU: `etl_manifest`
- **Mô tả:** Bảng lưu vết lịch sử nạp từng file dữ liệu, đóng vai trò then chốt cho tính lũy đẳng (Idempotency).
- **Vị trí lưu:** DuckDB (`metadata.duckdb`) hoặc PostgreSQL.

| Tên trường | Kiểu dữ liệu | Ý nghĩa |
|---|---|---|
| `file_name` | VARCHAR(255) | Tên file nguồn (vd: `BTCUSDT-aggTrades-2025-10-10.zip`) |
| `venue` | VARCHAR(10) | Sàn giao dịch (`binance`, `bybit`) |
| `symbol` | VARCHAR(20) | Cặp giao dịch |
| `period` | VARCHAR(10) | Kỳ dữ liệu (`YYYY-MM-DD` hoặc `YYYY-MM`) |
| `file_hash` | VARCHAR(64) | Mã băm SHA-256 tính từ file nguồn |
| `source_checksum` | VARCHAR(64) | Mã checksum do sàn công bố (nếu có, vd: Binance `.CHECKSUM`) |
| `row_count` | BIGINT | Tổng số dòng nạp thành công vào staging |
| `quarantine_count` | BIGINT | Số dòng bị cách ly do lỗi validation |
| `status` | VARCHAR(20) | Trạng thái: `'running'`, `'loaded'`, `'failed'` |
| `ingested_at` | TIMESTAMP | Thời điểm nạp hoàn thành |
| `error_msg` | TEXT | Chi tiết thông báo lỗi nếu nạp thất bại |

---

### 3. CÁC BẢNG DATA MART (PHỤC VỤ POWER BI)

#### 3.1. `mart_market_1m` (Tổng hợp thị trường theo khung 1 phút)
- **Hạt dữ liệu:** 1 dòng = 1 phút × 1 cặp tiền × 1 sàn giao dịch.
- **Mục đích:** Vẽ nến, theo dõi biến động giá và áp lực dòng lệnh Taker.

| Cột | Kiểu | Công thức / Ý nghĩa |
|---|---|---|
| `bucket_1m` | TIMESTAMP | Khởi đầu của khung 1 phút (làm tròn từ `trade_ts_utc`) |
| `venue` | VARCHAR(10) | `binance` / `bybit` |
| `symbol` | VARCHAR(20) | `BTCUSDT` / `SOLUSDT` |
| `open_price` | DOUBLE | Giá khớp lệnh đầu tiên trong phút |
| `high_price` | DOUBLE | Giá cao nhất trong phút |
| `low_price` | DOUBLE | Giá thấp nhất trong phút |
| `close_price` | DOUBLE | Giá cuối cùng trong phút |
| `vwap` | DOUBLE | $\sum(Price \times Quantity) / \sum Quantity$ |
| `total_quote_vol` | DOUBLE | Tổng giá trị giao dịch USDT trong phút |
| `buy_quote_vol` | DOUBLE | Tổng giá trị giao dịch Taker BUY |
| `sell_quote_vol` | DOUBLE | Tổng giá trị giao dịch Taker SELL |
| `net_volume_delta` | DOUBLE | `buy_quote_vol - sell_quote_vol` (Chênh lệch dòng tiền chủ động ròng trong phút) |
| `cvd_day` | DOUBLE | $\sum \text{net\_volume\_delta}$ lũy kế từ đầu ngày UTC (Cumulative Volume Delta – phát hiện phân kỳ âm cảnh báo sớm) |
| `tfi_1m` | DOUBLE | $(BuyVol - SellVol) / (BuyVol + SellVol)$ (Trade Flow Imbalance) |
| `trade_count` | BIGINT | Số lượng giao dịch trong phút |
| `event_window` | VARCHAR(30) | Phân khung giải phẫu ngày 10/10/2025 (theo Kaiko, 2025): `pre_tariff`, `5h_incubation_1457_2050`, `40m_cascade_2050_2130`, `post_cascade` |

#### 3.2. `mart_cross_venue_1m` (Chênh lệch giá liên sàn theo 1 phút)
- **Hạt dữ liệu:** 1 dòng = 1 phút × 1 cặp tiền (chỉ tính những phút cả 2 sàn đều có giao dịch).

| Cột | Kiểu | Công thức / Ý nghĩa |
|---|---|---|
| `bucket_1m` | TIMESTAMP | Thời điểm 1 phút |
| `symbol` | VARCHAR(20) | Cặp giao dịch |
| `vwap_binance` | DOUBLE | VWAP phút đó trên Binance |
| `vwap_bybit` | DOUBLE | VWAP phút đó trên Bybit |
| `mid_price` | DOUBLE | $(VWAP_{binance} + VWAP_{bybit}) / 2$ |
| `spread_bps` | DOUBLE | $(VWAP_{bybit} - VWAP_{binance}) / mid \times 10^4$ |
| `is_arbitrage_opportunity`| BOOLEAN | `ABS(spread_bps) > 10.5` (Vượt ngưỡng tổng phí taker 2 chân) |
| `is_dislocation_regime` | BOOLEAN | `ABS(spread_bps) > 20.0` (Cảnh báo tắc nghẽn thanh khoản cục bộ / hố đen thanh khoản liên sàn) |
| `phase` | VARCHAR(20) | Phân kỳ: `1_normal`, `2_shock`, `3_aftershock` |
| `event_window` | VARCHAR(30) | Cửa sổ sự kiện chi tiết ngày 10/10/2025 (`5h_incubation_1457_2050`, `40m_cascade_2050_2130`...) |
| `session` | VARCHAR(20) | Phiên thị trường: `Asia` (00-08h UTC), `Europe` (08-13h UTC), `US` (13-21h UTC), `Late` (21-24h UTC) |

#### 3.3. `mart_session_1h` (Chỉ số thanh khoản & Biến động theo 1 giờ)
- **Hạt dữ liệu:** 1 dòng = 1 giờ × 1 cặp tiền.

| Cột | Kiểu | Công thức / Ý nghĩa |
|---|---|---|
| `bucket_1h` | TIMESTAMP | Khung 1 giờ |
| `symbol` | VARCHAR(20) | Cặp giao dịch |
| `realized_volatility` | DOUBLE | Độ biến động thực tế tính từ độ lệch chuẩn lợi suất log khung 5 phút |
| `binance_vol_share` | DOUBLE | Tỷ trọng khối lượng giao dịch Binance / Tổng 2 sàn |
| `bybit_vol_share` | DOUBLE | Tỷ trọng khối lượng giao dịch Bybit / Tổng 2 sàn |
| `avg_spread_bps` | DOUBLE | Chênh lệch giá trung bình trong giờ |
| `max_spread_bps` | DOUBLE | Chênh lệch giá lớn nhất trong giờ |
