# Thiết kế Dashboard Power BI Desktop — DA-DE01
## Hệ thống Tích hợp Dữ liệu Đa sàn (Binance & Bybit) & Phân tích Vi cấu trúc Thị trường

Tài liệu này là bản thiết kế chi tiết để dựng tệp `.pbix` trong **Power BI Desktop**, sử dụng trực tiếp 3 tệp Parquet thật đã xuất tại `02. Pipeline ETL/data/mart/` (`517,918,864` giao dịch gốc → `40.63 MB` Parquet ZSTD).

---

## 1. Nạp dữ liệu & Mô hình dữ liệu (Data Model)

### 1.1. Nạp 3 bảng Fact Parquet (`Get Data → Parquet`)
Mở Power BI Desktop → **Get Data → More... → File → Parquet** và nạp lần lượt 3 tệp:
1. `Mart_Market_1m` ← `02. Pipeline ETL/data/mart/mart_market_1m.parquet` (`524,160` dòng)
2. `Mart_Cross_Venue_1m` ← `02. Pipeline ETL/data/mart/mart_cross_venue_1m.parquet` (`262,080` dòng)
3. `Mart_Session_1h` ← `02. Pipeline ETL/data/mart/mart_session_1h.parquet` (`4,368` dòng)

### 1.2. Tạo 2 bảng Dim dùng chung (Power Query / DAX Calculated Table)
Để các Slicer (`Symbol`, `Phase`, `Session`, `Ngày`) lọc đồng thời cả 3 bảng Fact mà không bị vòng lặp quan hệ:

- **Bảng `Dim_Symbol` (DAX New Table):**
  ```dax
  Dim_Symbol = DATATABLE("symbol", STRING, {{"BTCUSDT"}, {"SOLUSDT"}})
  ```
- **Bảng `Dim_Phase` (DAX New Table):**
  ```dax
  Dim_Phase = DATATABLE(
      "phase", STRING,
      "phase_label", STRING,
      "sort_order", INTEGER,
      {
          {"1_normal", "Hồi 1: Bình thường (09/09–09/10)", 1},
          {"2_shock", "Hồi 2: Cú sốc 10–12/10", 2},
          {"3_aftershock", "Hồi 3: Hậu chấn (13/10–30/11)", 3}
      }
  )
  ```
- **Thiết lập Relationships (Model View, `1 : *`, Single direction):**
  - `Dim_Symbol[symbol]` → `Mart_Market_1m[symbol]`
  - `Dim_Symbol[symbol]` → `Mart_Cross_Venue_1m[symbol]`
  - `Dim_Symbol[symbol]` → `Mart_Session_1h[symbol]`
  - `Dim_Phase[phase]` → `Mart_Cross_Venue_1m[phase]`
  - `Dim_Phase[phase]` → `Mart_Session_1h[phase]`

---

## 2. Bộ thước đo DAX bổ sung (ngoài 9 Measure trong `PowerBI_DAX_Dictionary.md`)

```dax
Total_Quote_Vol_Billion =
DIVIDE(SUM('Mart_Market_1m'[total_quote_vol]), 1000000000, 0)

Abs_Spread_P95 =
PERCENTILEX.INC('Mart_Cross_Venue_1m', ABS('Mart_Cross_Venue_1m'[spread_bps]), 0.95)

Pct_Dislocation_Regime =
DIVIDE(
    CALCULATE(COUNTROWS('Mart_Cross_Venue_1m'), 'Mart_Cross_Venue_1m'[is_dislocation_regime] = TRUE()),
    COUNTROWS('Mart_Cross_Venue_1m'),
    0
) * 100
```

---

## 3. Bố cục 4 Trang Dashboard (16:9 — `1280 × 720 px`)

**Bảng màu thống nhất (Theme):**
- Nền trang: `#F8FAFC` | Thẻ (Card): `#FFFFFF` viền `#E2E8F0`
- Xanh chủ đạo (Binance / Normal): `#0B3C8A` | Cam/Vàng (Bybit): `#F59E0B`
- Đỏ cảnh báo (Shock / Dislocation `>20 bps`): `#DC2626` | Xanh ngọc (Positive TFI): `#059669`

### Trang 1: `01_Executive_Overview` (Tổng quan 3 Hồi & Cảnh báo sớm)
- **Thanh Slicer trên cùng:** `Dim_Symbol[symbol]` (Tile: BTCUSDT / SOLUSDT), `Dim_Phase[phase_label]`.
- **Hàng 1 — 5 KPI Cards:**
  1. `Total_Quote_Vol_Billion` (Định dạng `0.00 "B USDT"`)
  2. `Spread_Bps_Median` (`0.00 "bps"`)
  3. `Abs_Spread_P95` (`0.00 "bps"`)
  4. `Pct_Arbitrage_Opportunity` (`0.00"%"`)
  5. `Early_Warning_Signal` (Conditional Formatting: nền `#FEE2E2` chữ `#B91C1C` khi cảnh báo)
- **Hàng 2 — 2 Biểu đồ chính (50% / 50%):**
  - *Trái:* **Clustered Column Chart** — *Chênh lệch giá & Tỷ lệ vượt phí theo 3 Hồi* (`X = Dim_Phase[phase_label]`, `Y = Abs_Spread_P95`, `Pct_Arbitrage_Opportunity`).
  - *Phải:* **Line Chart** — *Diễn biến Biến động Thực tế (RV) theo ngày* (`X = Mart_Session_1h[bucket_1h]`, `Y = Realized_Volatility_Avg`, `Legend = Dim_Symbol[symbol]`).
- **Hàng 3 — Bảng tổng hợp (Matrix):** `Rows = Dim_Symbol[symbol], Dim_Phase[phase_label]`, `Values = Spread_Bps_Median, Abs_Spread_P95, Pct_Arbitrage_Opportunity, Pct_Dislocation_Regime, Realized_Volatility_Avg, TFI_Weighted`.

### Trang 2: `02_Oct10_Flash_Crash` (Giải phẫu Cú sốc 10/10/2025 — Theo Khung giờ UTC)
- **Bộ lọc trang (Page Filter):** `Mart_Market_1m[event_window] <> "none"` (chỉ giữ ngày `2025-10-10`).
- **Hàng 1 — 4 KPI Cards (Cửa sổ `40m_cascade_2050_2130`):**
  - `Volume_Spike_Multiplier` (`48.19×` BTC, `27.43×` SOL)
  - `Abs_Spread_P95` (`72.95 bps` BTC, `238.89 bps` SOL)
  - `TFI_Weighted` (`-0.0983` BTC)
  - `Pct_Arbitrage_Opportunity` (`36.59%` BTC, `41.46%` SOL)
- **Hàng 2 — Line & Stacked Column Chart (60% rộng):**
  - *Cảnh báo sớm 5 tiếng (`14:57–20:50`) & Thác thanh lý (`20:50–21:30`):* `X = Mart_Market_1m[bucket_1m]`, `Column Y = Mart_Market_1m[total_quote_vol]`, `Line Y = CVD_Cumulative` (thể hiện CVD lao dốc âm trước giờ G).
- **Hàng 3 — Bar Chart (40% rộng):** *So sánh Volume Spike Ratio theo 4 cửa sổ (`pre_tariff`, `5h_incubation_1457_2050`, `40m_cascade_2050_2130`, `post_cascade`)*.

### Trang 3: `03_Cross_Venue_Arbitrage` (Chênh lệch giá & Tắc nghẽn thanh khoản)
- **Biểu đồ chính (Line Chart + Constant Reference Lines):** `X = Mart_Cross_Venue_1m[bucket_1m]`, `Y = Mart_Cross_Venue_1m[spread_bps]`, thêm 2 đường tham chiếu ngang tại `+10.5` / `-10.5` bps (ngưỡng phí) và `+20` / `-20` bps (dislocation).
- **Biểu đồ phụ (Stacked Bar 100% theo `session`):** So sánh tỷ lệ phút `is_arbitrage_opportunity` và `is_dislocation_regime` giữa 4 phiên `Asia`, `Europe`, `US`, `Late`.

### Trang 4: `04_Liquidity_and_Volatility` (Thị phần Thanh khoản & Rủi ro 1H)
- **100% Stacked Area Chart:** `X = Mart_Session_1h[bucket_1h]`, `Y = Mart_Session_1h[binance_vol_share]` và `bybit_vol_share` (theo dõi dịch chuyển thanh khoản Binance vs Bybit qua 3 hồi).
- **Scatter Chart:** `X = Realized_Volatility_Avg`, `Y = Abs_Spread_P95`, `Details = Mart_Session_1h[bucket_1h]`, `Legend = Dim_Phase[phase_label]` (chứng minh tương quan thuận giữa biến động giá và độ giãn spread liên sàn).
