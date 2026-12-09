# Báo cáo Phân tích Định lượng Cú sốc Thanh lý 3 Hồi (DA-DE01)

## 1. Tổng hợp Biến động & Độ nhạy Ngưỡng Phí theo 3 Hồi

| Symbol | Phase | N (phút) | Mean Spread (bps) | Median Spread (bps) | P95 Spread (bps) | P99 Spread (bps) | >5 bps (%) | >10.5 bps (%) | >20 bps (%) | Mean RV | Mean TFI |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| BTCUSDT | 1_normal | 56,160 | 0.0774 | 0.0880 | 2.0103 | 3.0332 | 0.22% | 0.00% | 0.00% | 0.002331 | -0.0061 |
| BTCUSDT | 2_shock | 4,320 | 0.4121 | 0.7052 | 3.6648 | 6.3370 | 4.51% | 0.93% | 0.65% | 0.005570 | -0.0089 |
| BTCUSDT | 3_aftershock | 70,560 | -0.0433 | -0.0520 | 2.1281 | 3.5924 | 0.57% | 0.02% | 0.00% | 0.004025 | -0.0032 |
| SOLUSDT | 1_normal | 56,160 | 0.1329 | 0.0952 | 3.5941 | 5.4927 | 2.55% | 0.06% | 0.01% | 0.005317 | -0.0034 |
| SOLUSDT | 2_shock | 4,320 | 0.4792 | 1.5294 | 9.0660 | 15.1295 | 21.94% | 5.19% | 1.88% | 0.012791 | -0.0086 |
| SOLUSDT | 3_aftershock | 70,560 | 0.0681 | 0.0389 | 3.7237 | 5.9071 | 3.42% | 0.14% | 0.01% | 0.007097 | 0.0003 |

## 2. Giải phẫu 4 Khung giờ Ngày 10/10/2025 (UTC)

| Symbol | Khung giờ | N (phút) | Tổng KL (USDT) | Trung vị KL/phút | Volume Spike Ratio | Trung vị |Spread| (bps) | P95 |Spread| (bps) | >10.5 bps (%) | Mean TFI |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| BTCUSDT | pre_tariff | 897 | 11,379,710,724.05 | 7,817,921.55 | 1.02x | 1.4166 | 3.4169 | 0.00% | 0.0009 |
| BTCUSDT | 5h_incubation_1457_2050 | 353 | 23,322,053,137.89 | 39,610,708.51 | 5.18x | 1.0582 | 3.2203 | 0.00% | 0.0427 |
| BTCUSDT | 40m_cascade_2050_2130 | 41 | 24,427,136,229.37 | 368,169,792.11 | 48.19x | 4.2931 | 72.9487 | 36.59% | -0.0983 |
| BTCUSDT | post_cascade | 149 | 16,771,157,794.12 | 87,336,645.12 | 11.43x | 5.7008 | 31.1012 | 15.44% | -0.0218 |
| SOLUSDT | pre_tariff | 897 | 3,753,396,427.53 | 2,909,840.05 | 0.84x | 0.9119 | 3.1183 | 0.00% | -0.0243 |
| SOLUSDT | 5h_incubation_1457_2050 | 353 | 6,412,522,799.68 | 10,245,850.33 | 2.95x | 1.6754 | 6.2015 | 1.70% | 0.0066 |
| SOLUSDT | 40m_cascade_2050_2130 | 41 | 5,499,878,701.44 | 95,159,361.99 | 27.43x | 9.4026 | 238.8850 | 41.46% | -0.0689 |
| SOLUSDT | post_cascade | 149 | 3,974,051,666.79 | 20,043,842.16 | 5.78x | 15.5521 | 265.5570 | 64.43% | -0.0130 |

## 3. Kiểm định Thống kê Phi tham số (Kruskal-Wallis & Mann-Whitney U)

| Symbol | Chỉ số | Kiểm định | Statistic | p-value | Có ý nghĩa (α=0.01) |
|---|---|---|---:|---:|:---:|
| BTCUSDT | abs_spread_bps | kruskal_wallis_3_phases | 805.4829 | 1.235e-175 | YES |
| BTCUSDT | abs_spread_bps | mann_whitney_u_shock_vs_normal | 152379431.0000 | 9.546e-174 | YES |
| SOLUSDT | abs_spread_bps | kruskal_wallis_3_phases | 1351.2815 | 3.741e-294 | YES |
| SOLUSDT | abs_spread_bps | mann_whitney_u_shock_vs_normal | 161576007.0000 | 2.239e-290 | YES |
| BTCUSDT | realized_volatility | kruskal_wallis_3_phases | 475.3773 | 5.931e-104 | YES |
| BTCUSDT | realized_volatility | mann_whitney_u_shock_vs_normal | 54642.0000 | 1.381e-18 | YES |
| SOLUSDT | realized_volatility | kruskal_wallis_3_phases | 206.1650 | 1.705e-45 | YES |
| SOLUSDT | realized_volatility | mann_whitney_u_shock_vs_normal | 55194.0000 | 1.703e-19 | YES |

## 4. Phân tích Dẫn giá Liên sàn (Cross-Correlation Lead-Lag trong Hồi 2)

| Symbol | Peak Lag (phút) | Max Corr | Sàn dẫn giá (Leader) |
|---|---:|---:|---|
| BTCUSDT | +0 | 0.9748 | simultaneous |
| SOLUSDT | +0 | 0.8950 | simultaneous |
