# Báo cáo Phân tích Định lượng Cú sốc Thanh lý 3 Hồi (DA-DE01)

## 1. Tổng hợp Biến động & Độ nhạy Ngưỡng Phí theo 3 Hồi

| Symbol | Phase | N (phút) | Mean Spread (bps) | Median Spread (bps) | P95 Spread (bps) | P99 Spread (bps) | >5 bps (%) | >10.5 bps (%) | >20 bps (%) | Mean RV | Mean TFI |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| BTCUSDT | 1_normal | 56,160 | 1.2075 | 1.2087 | 3.6676 | 4.7057 | 0.64% | 0.00% | 0.00% | 0.004972 | 0.0203 |
| BTCUSDT | 2_shock | 4,320 | 13.8185 | 13.7990 | 56.4102 | 74.2795 | 86.37% | 71.53% | 49.33% | 0.062687 | -0.1516 |
| BTCUSDT | 3_aftershock | 70,560 | 5.4870 | 5.4951 | 10.4339 | 12.4660 | 56.70% | 4.82% | 0.00% | 0.013102 | 0.0202 |
| SOLUSDT | 1_normal | 56,160 | 1.1984 | 1.1905 | 3.6567 | 4.7066 | 0.51% | 0.00% | 0.00% | 0.005030 | 0.0201 |
| SOLUSDT | 2_shock | 4,320 | 14.8336 | 14.7913 | 55.5715 | 73.9159 | 86.41% | 72.34% | 51.46% | 0.061125 | -0.1513 |
| SOLUSDT | 3_aftershock | 70,560 | 5.5001 | 5.5036 | 10.4069 | 12.4635 | 56.71% | 4.67% | 0.00% | 0.013140 | 0.0202 |

## 2. Giải phẫu 4 Khung giờ Ngày 10/10/2025 (UTC)

| Symbol | Khung giờ | N (phút) | Tổng KL (USDT) | Trung vị KL/phút | Volume Spike Ratio | Trung vị |Spread| (bps) | P95 |Spread| (bps) | >10.5 bps (%) | Mean TFI |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| BTCUSDT | pre_tariff | 897 | 53,863,522,152.57 | 60,174,143.55 | 6.02x | 20.2146 | 60.3591 | 72.35% | -0.1425 |
| BTCUSDT | 5h_incubation_1457_2050 | 353 | 21,324,103,720.09 | 60,450,322.55 | 6.05x | 21.6253 | 56.7482 | 70.25% | -0.1665 |
| BTCUSDT | 40m_cascade_2050_2130 | 41 | 10,440,256,409.78 | 258,744,540.34 | 25.90x | 25.8192 | 75.8449 | 68.29% | -0.5723 |
| BTCUSDT | post_cascade | 149 | 8,931,902,249.74 | 59,821,981.73 | 5.99x | 19.0604 | 49.6487 | 73.83% | -0.1532 |
| SOLUSDT | pre_tariff | 897 | 12,877,166,247.42 | 14,409,873.25 | 6.00x | 20.2890 | 57.5922 | 72.91% | -0.1466 |
| SOLUSDT | 5h_incubation_1457_2050 | 353 | 5,063,532,254.99 | 14,408,573.75 | 6.00x | 22.4440 | 51.1900 | 75.64% | -0.1538 |
| SOLUSDT | 40m_cascade_2050_2130 | 41 | 2,414,893,197.25 | 59,606,059.70 | 24.83x | 27.5923 | 59.1531 | 85.37% | -0.5979 |
| SOLUSDT | post_cascade | 149 | 2,148,450,909.23 | 14,363,398.29 | 5.98x | 21.9430 | 58.5626 | 74.50% | -0.1504 |

## 3. Kiểm định Thống kê Phi tham số (Kruskal-Wallis & Mann-Whitney U)

| Symbol | Chỉ số | Kiểm định | Statistic | p-value | Có ý nghĩa (α=0.01) |
|---|---|---|---:|---:|:---:|
| BTCUSDT | abs_spread_bps | kruskal_wallis_3_phases | 65658.1991 | 0.000e+00 | YES |
| BTCUSDT | abs_spread_bps | mann_whitney_u_shock_vs_normal | 231565309.0000 | 0.000e+00 | YES |
| SOLUSDT | abs_spread_bps | kruskal_wallis_3_phases | 65911.4621 | 0.000e+00 | YES |
| SOLUSDT | abs_spread_bps | mann_whitney_u_shock_vs_normal | 232491852.0000 | 0.000e+00 | YES |
| BTCUSDT | realized_volatility | kruskal_wallis_3_phases | 1537.5867 | 0.000e+00 | YES |
| BTCUSDT | realized_volatility | mann_whitney_u_shock_vs_normal | 67392.0000 | 1.737e-45 | YES |
| SOLUSDT | realized_volatility | kruskal_wallis_3_phases | 1532.6538 | 0.000e+00 | YES |
| SOLUSDT | realized_volatility | mann_whitney_u_shock_vs_normal | 67392.0000 | 1.737e-45 | YES |

## 4. Phân tích Dẫn giá Liên sàn (Cross-Correlation Lead-Lag trong Hồi 2)

| Symbol | Peak Lag (phút) | Max Corr | Sàn dẫn giá (Leader) |
|---|---:|---:|---|
| BTCUSDT | +1 | 0.9472 | binance |
| SOLUSDT | +1 | 0.9474 | binance |
