# MA TRẬN TEST CASE KIỂM THỬ HỆ THỐNG & ĐỐI SOÁT (SIT & RECONCILIATION)
## Đề tài: Pipeline Dữ liệu Tăng dần Đa sàn (Binance & Bybit)

---

### PHẦN 1: KIỂM THỬ TÍCH HỢP HỆ THỐNG ETL (SIT TEST CASES)

| Test Case ID | Tên kịch bản | Đối tượng kiểm tra | Các bước thực hiện | Kết quả kỳ vọng | Mức độ |
|---|---|---|---|---|---|
| `TC-SIT-001` | Kiểm tra cấu trúc Schema (Schema Check) | `staging_trades` | Nạp file mẫu Binance & Bybit vào staging | Đủ 11 cột Canonical Schema, đúng kiểu dữ liệu, không lỗi parser | Critical |
| `TC-SIT-002` | Kiểm tra tính duy nhất (Uniqueness) | Khóa chính `(venue, symbol, trade_id)` | Chạy SQL đếm trùng lặp trên staging | Số lượng bản ghi trùng = 0 (`COUNT(*) = COUNT(DISTINCT)`) | Critical |
| `TC-SIT-003` | Kiểm tra tính hợp lệ dữ liệu (Range Check) | `price`, `quantity`, `quote_volume` | Quét các giá trị `price <= 0` hoặc `quantity <= 0` | Số lượng bản ghi vi phạm = 0 | Critical |
| `TC-SIT-004` | Kiểm tra tính hợp lệ thời gian (Timestamp Check)| `trade_ts_utc`, `trade_date` | So sánh thời gian giao dịch với kỳ nạp | Không có bản ghi nào lọt ngoài phạm vi tháng nạp | Critical |
| `TC-SIT-005` | Kiểm tra cách ly dữ liệu lỗi (Quarantine Check) | Bảng / Thư mục `quarantine` | Cố ý đưa vào 1 dòng có `price = -1` hoặc sai định dạng | Dòng lỗi tự động bị tách sang `quarantine` kèm lý do, pipeline không crash | High |
| `TC-SIT-006` | Kiểm tra tính lũy đẳng (Idempotency Check) | `etl_manifest` & `staging_trades` | Chạy lệnh nạp cùng 1 file 2 lần liên tiếp | Lần 2 phát hiện trùng mã hash SHA-256, số dòng nạp thêm = 0, `status = 'skipped'` | Critical |
| `TC-SIT-007` | Kiểm tra xử lý Schema Drift | File nguồn đổi tên cột | Đổi tên cột `size` -> `volume` trong file Bybit | Pipeline phát hiện thiếu cột bắt buộc, ghi log cảnh báo, đánh dấu `status = 'failed'` | High |
| `TC-SIT-008` | Kiểm tra khả năng chịu lỗi (Corrupted File) | File hỏng | Cắt file zip/gz còn 50% dung lượng | Báo lỗi corrupt an toàn, không làm hỏng các phân vùng dữ liệu cũ | High |

---

### PHẦN 2: ĐỐI SOÁT NGHIỆP VỤ & SỐ LIỆU TẦNG MART (RECONCILIATION TEST CASES)

| Test Case ID | Chỉ số đối soát | Đối tượng so sánh | Công thức kiểm tra | Dung sai cho phép |
|---|---|---|---|---|
| `TC-REC-001` | Đối soát số lượng dòng (Row Count) | Raw file vs Staging table | `SUM(rows_raw) = row_count_staging + quarantine_count` | 0 dòng chênh lệch |
| `TC-REC-002` | Đối soát tổng giá trị giao dịch (Quote Volume) | Staging vs Data Mart `mart_market_1m` | $\sum \text{quote\_volume}_{staging} = \sum \text{total\_quote\_vol}_{mart\_1m}$ | $\le 10^{-4}$ (do làm tròn float) |
| `TC-REC-003` | Đối soát tính logic của VWAP | `mart_market_1m` | $\text{low\_price} \le \text{vwap} \le \text{high\_price}$ | 100% bản ghi thỏa mãn |
| `TC-REC-004` | Đối soát cân bằng dòng lệnh TFI | `mart_market_1m` | $-1.0 \le \text{tfi\_1m} \le 1.0$ | 100% bản ghi thỏa mãn |
| `TC-REC-005` | Đối soát chênh lệch giá liên sàn | `mart_cross_venue_1m` | `mid_price = (vwap_binance + vwap_bybit) / 2` | Đúng tuyệt đối |
| `TC-REC-006` | Đối soát giữa Dashboard Power BI và SQL | Visual Card vs SQL Query | So sánh kết quả tính `avg_spread_bps` trên Power BI và DuckDB | Trùng khớp 100% |
