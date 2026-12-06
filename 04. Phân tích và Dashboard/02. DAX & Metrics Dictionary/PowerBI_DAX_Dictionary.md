# TỪ ĐIỂN CHỈ SỐ NGHIỆP VỤ & CÔNG THỨC DAX (POWER BI METRICS DICTIONARY)
## Đề tài: Pipeline Dữ liệu Tăng dần Đa sàn (Binance & Bybit) — Khóa luận tốt nghiệp

Tài liệu này định nghĩa chi tiết toàn bộ các thước đo (Measures) trên Power BI, bảng nguồn tương ứng và công thức DAX chuẩn xác.

---

### 1. BẢNG NGUỒN (DATA MODEL TRONG POWER BI)
Power BI sẽ nạp trực tiếp các file Parquet từ thư mục `02. Pipeline ETL/data/mart/`:
- `Mart_Market_1m`: Bảng fact nến và khối lượng 1 phút theo sàn.
- `Mart_Cross_Venue_1m`: Bảng fact chênh lệch giá và cơ hội arbitrage liên sàn 1 phút.
- `Mart_Session_1h`: Bảng fact biến động thực tế và thị phần thanh khoản 1 giờ.

---

### 2. DANH MỤC THƯỚC ĐO DAX (DAX MEASURES)

#### Nhóm 1: Chênh lệch giá liên sàn (Cross-Exchange Spread)

##### 1. `Spread_Bps_Avg`
- **Ý nghĩa:** Chênh lệch giá trung bình giữa Bybit và Binance (tính bằng basis points - bps).
- **Công thức DAX:**
```dax
Spread_Bps_Avg = 
AVERAGE('Mart_Cross_Venue_1m'[spread_bps])
```

##### 2. `Spread_Bps_Median`
- **Ý nghĩa:** Trung vị chênh lệch giá (tránh bị lệch bởi các cây nến quét thanh lý đột biến).
- **Công thức DAX:**
```dax
Spread_Bps_Median = 
MEDIAN('Mart_Cross_Venue_1m'[spread_bps])
```

##### 3. `Pct_Arbitrage_Opportunity`
- **Ý nghĩa:** Tỷ lệ phần trăm thời gian xuất hiện cơ hội arbitrage sau khi trừ tổng phí giao dịch Taker 2 chân (ngưỡng 10.5 bps).
- **Công thức DAX:**
```dax
Pct_Arbitrage_Opportunity = 
DIVIDE(
    CALCULATE(COUNTROWS('Mart_Cross_Venue_1m'), 'Mart_Cross_Venue_1m'[is_arbitrage_opportunity] = TRUE()),
    COUNTROWS('Mart_Cross_Venue_1m'),
    0
) * 100
```

---

#### Nhóm 2: Áp lực Dòng lệnh Taker & Cảnh báo sớm (TFI & CVD Early Warning)

##### 4. `TFI_Weighted`
- **Ý nghĩa:** Mất cân bằng dòng lệnh có trọng số theo khối lượng giao dịch.
- **Giá trị:** Nằm trong khoảng `[-1, 1]` (> 0: phe Mua áp đảo; < 0: phe Bán áp đảo).
- **Công thức DAX:**
```dax
TFI_Weighted = 
VAR TotalBuy = SUM('Mart_Market_1m'[buy_quote_vol])
VAR TotalSell = SUM('Mart_Market_1m'[sell_quote_vol])
RETURN
    DIVIDE(TotalBuy - TotalSell, TotalBuy + TotalSell, 0)
```

##### 5. `CVD_Cumulative` (Cumulative Volume Delta – Tín hiệu cảnh báo sớm 5 tiếng trước cú sập)
- **Ý nghĩa:** Tổng lũy kế chênh lệch khối lượng Mua chủ động trừ Bán chủ động (`Buy - Sell`) theo thời gian. Trong khoảng 14:57 – 20:50 UTC ngày 10/10/2025, khi giá chưa sập mạnh nhưng `CVD_Cumulative` lao dốc âm liên tục, đây là chỉ báo cảnh báo sớm để hạ đòn bẩy trước cửa sổ thanh lý 20:50 UTC.
- **Công thức DAX:**
```dax
CVD_Cumulative = 
CALCULATE(
    SUM('Mart_Market_1m'[net_volume_delta]),
    FILTER(
        ALLSELECTED('Mart_Market_1m'[bucket_1m]),
        'Mart_Market_1m'[bucket_1m] <= MAX('Mart_Market_1m'[bucket_1m])
    )
)
```

##### 6. `Volume_Spike_Multiplier` (Hệ số đột biến khối lượng thanh lý)
- **Ý nghĩa:** Đo cường độ khối lượng tại phút hiện tại gấp bao nhiêu lần mức khối lượng trung vị bình thường (kiểm chứng mốc >20× trong cửa sổ 20:50–21:30 UTC của Kaiko).
- **Công thức DAX:**
```dax
Volume_Spike_Multiplier = 
VAR CurrentVol = SUM('Mart_Market_1m'[total_quote_vol])
VAR BaselineMedianVol = 
    CALCULATE(
        MEDIAN('Mart_Market_1m'[total_quote_vol]),
        ALL('Mart_Market_1m'[bucket_1m])
    )
RETURN
    DIVIDE(CurrentVol, BaselineMedianVol, 0)
```

---

#### Nhóm 3: Thanh khoản & Biến động (Liquidity & Volatility)

##### 7. `Binance_Liquidity_Share`
- **Ý nghĩa:** Tỷ trọng thị phần thanh khoản của Binance so với Bybit.
- **Công thức DAX:**
```dax
Binance_Liquidity_Share = 
AVERAGE('Mart_Session_1h'[binance_vol_share]) * 100
```

##### 8. `Realized_Volatility_Avg`
- **Ý nghĩa:** Mức độ rủi ro / biến động thực tế trung bình theo phiên hoặc giai đoạn.
- **Công thức DAX:**
```dax
Realized_Volatility_Avg = 
AVERAGE('Mart_Session_1h'[realized_volatility])
```

##### 9. `Early_Warning_Signal` (Cờ cảnh báo rủi ro thanh lý dây chuyền)
- **Ý nghĩa:** Bật cảnh báo (`"CẢNH BÁO RỦI RO CAO"`) khi đồng thời xuất hiện áp lực bán chủ động mạnh (`TFI_Weighted < -0.25`) và độ lệch giá liên sàn vượt ngưỡng phí (`ABS(Spread_Bps_Avg) > 10.5`).
- **Công thức DAX:**
```dax
Early_Warning_Signal = 
IF(
    [TFI_Weighted] < -0.25 && ABS([Spread_Bps_Avg]) > 10.5,
    "CẢNH BÁO: TẮC NGHẼN THANH KHOẢN & XẢ LỆNH",
    "BÌNH THƯỜNG"
)
```
