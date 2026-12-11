from pathlib import Path

import pandas as pd

from main import main as cli_main
from src.analytics.shock_analysis import run_shock_analysis
from src.pipeline import run_pipeline


def test_shock_analysis_exports_all_tables_and_detects_phase_shift(
    sample_config, make_binance_zip, make_bybit_gz, tmp_path: Path
):
    """Kiểm thử toàn diện bước phân tích 3 hồi, ngưỡng phí, kiểm định thống kê và xuất báo cáo.

    Tại sao cần kiểm thử này:
    - Xác minh `run_shock_analysis` đọc đúng 3 bảng Data Mart Parquet do pipeline sinh ra.
    - Đảm bảo độ nhạy ngưỡng phí `5 / 10.5 / 20 bps` tăng mạnh ở Hồi 2 (`2_shock`) so với Hồi 1 (`1_normal`)
      và tuân thủ tính đơn điệu `pct_above_5bps >= pct_above_10_5bps >= pct_above_20bps`.
    - Đảm bảo kiểm định phi tham số (`Kruskal-Wallis` / `Mann-Whitney U`) phát hiện sự khác biệt
      có ý nghĩa thống kê (`p_value < 0.01`) giữa các hồi.
    """
    raw_bz = sample_config.raw_dir / "binance"
    raw_by = sample_config.raw_dir / "bybit"
    raw_bz.mkdir(parents=True, exist_ok=True)
    raw_by.mkdir(parents=True, exist_ok=True)

    # Hồi 1 (2025-09-10): spread nhỏ (~1 bps), khối lượng nhỏ (1 BTC/phút)
    bz_sep = [(i, 110000.0 + (i % 5) * 10, 1.0, i, i, 1757462400000 + i * 60000, False) for i in range(20)]
    by_sep = [
        (1757462401.0 + i * 60, "BTCUSDT", "Buy", 1.0, 110011.0 + (i % 5) * 10, "PlusTick", f"s-{i}", 1.0, 1.0, 110011.0, 0)
        for i in range(20)
    ]

    # Hồi 2 (2025-10-10 20:55..21:14 UTC - cửa sổ 40m_cascade_2050_2130):
    # spread lớn (~25 bps > 20 bps), khối lượng đột biến (30 BTC/phút, SELL áp đảo)
    bz_oct = [(100 + i, 105000.0 - i * 200, 30.0, i, i, 1760129700000 + i * 60000, True) for i in range(20)]
    by_oct = [
        (1760129701.0 + i * 60, "BTCUSDT", "Sell", 30.0, 105265.0 - i * 200, "MinusTick", f"o-{i}", 1.0, 30.0, 3157950.0, 0)
        for i in range(20)
    ]

    # Hồi 3 (2025-11-10): spread trung bình (~8 bps)
    bz_nov = [(200 + i, 92000.0 + (i % 4) * 20, 2.0, i, i, 1762732800000 + i * 60000, False) for i in range(20)]
    by_nov = [
        (1762732801.0 + i * 60, "BTCUSDT", "Buy", 2.0, 92073.6 + (i % 4) * 20, "PlusTick", f"n-{i}", 1.0, 2.0, 184147.2, 0)
        for i in range(20)
    ]

    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-09.zip", bz_sep)
    make_bybit_gz(raw_by / "BTCUSDT2025-09-10.csv.gz", by_sep)
    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-10.zip", bz_oct)
    make_bybit_gz(raw_by / "BTCUSDT2025-10-10.csv.gz", by_oct)
    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-11.zip", bz_nov)
    make_bybit_gz(raw_by / "BTCUSDT2025-11-10.csv.gz", by_nov)

    run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-11", symbols=("BTCUSDT",))
    out = run_shock_analysis(sample_config, tmp_path / "analytics_out")

    # Kiểm tra bảng tổng hợp 3 hồi và tính đơn điệu theo 3 ngưỡng phí
    phases = pd.read_csv(out.phase_summary_csv).set_index("phase")
    assert phases.loc["2_shock", "pct_above_10_5bps"] > phases.loc["1_normal", "pct_above_10_5bps"]
    assert phases.loc["2_shock", "pct_above_5bps"] >= phases.loc["2_shock", "pct_above_10_5bps"] >= phases.loc["2_shock", "pct_above_20bps"]

    # Kiểm tra bảng kiểm định thống kê phi tham số
    ht = pd.read_csv(out.hypothesis_tests_csv)
    assert (ht["p_value"] < 0.01).any()

    # Kiểm tra bảng cửa sổ 10/10/2025 có Volume Spike Ratio > 1 cho cửa sổ 40m_cascade_2050_2130
    oct10 = pd.read_csv(out.oct10_windows_csv)
    cascade = oct10[oct10["event_window"] == "40m_cascade_2050_2130"]
    assert not cascade.empty
    assert float(cascade["volume_spike_ratio"].iloc[0]) > 10.0

    # Kiểm tra đủ các tệp đầu ra
    assert out.oct10_windows_csv.exists() and out.lead_lag_csv.exists() and out.markdown_summary.exists()


def test_lead_lag_identifies_binance_leader_and_cli_analyze(
    sample_config, tmp_path: Path
):
    """Kiểm thử quy ước dấu tương quan chéo `lead_lag` và lệnh CLI `analyze`.

    Tại sao cần kiểm thử này:
    - Quy ước `corr(r_binance[t], r_bybit[t + lag])`: nếu giá Bybit phản ứng trễ 1 phút so với Binance
      (`r_bybit[t + 1] == r_binance[t]`), thì tại `lag = +1` tương quan phải đạt cực đại và nhãn `leader == 'binance'`.
    - Đồng thời xác minh subcommand `main.py analyze` chạy thành công từ CLI.
    """
    # Tạo trực tiếp 3 bảng Mart tối giản trong sample_config.mart_dir để cô lập kiểm thử lead-lag
    n_pts = 25
    base_ts = pd.Timestamp("2025-10-10 20:50:00")
    ts_list = [base_ts + pd.Timedelta(minutes=i) for i in range(n_pts)]
    # Chuỗi lợi suất ngẫu nhiên cố định (không tuần hoàn) cho Binance, Bybit dịch trễ đúng 1 phút (lag = +1)
    import numpy as np

    rng = np.random.default_rng(7)
    bz_vwap = [100000.0]
    for r in rng.normal(0.0, 0.005, n_pts - 1):
        bz_vwap.append(float(bz_vwap[-1] * (1.0 + r)))
    # Bybit lặp lại biến động của Binance ở phút t-1 (tức r_bybit[t+1] == r_binance[t])
    by_vwap = [100000.0] + bz_vwap[:-1]

    df_cross = pd.DataFrame(
        {
            "bucket_1m": ts_list,
            "symbol": ["BTCUSDT"] * n_pts,
            "vwap_binance": bz_vwap,
            "vwap_bybit": by_vwap,
            "mid_price": [(a + b) / 2.0 for a, b in zip(bz_vwap, by_vwap)],
            "spread_bps": [((b - a) / ((a + b) / 2.0)) * 10000.0 for a, b in zip(bz_vwap, by_vwap)],
            "is_arbitrage_opportunity": [True] * n_pts,
            "is_dislocation_regime": [False] * n_pts,
            "phase": ["2_shock"] * n_pts,
            "event_window": ["40m_cascade_2050_2130"] * n_pts,
            "session": ["US"] * n_pts,
        }
    )
    df_market = pd.DataFrame(
        {
            "bucket_1m": ts_list + ts_list,
            "venue": ["binance"] * n_pts + ["bybit"] * n_pts,
            "symbol": ["BTCUSDT"] * (2 * n_pts),
            "open_price": bz_vwap + by_vwap,
            "high_price": bz_vwap + by_vwap,
            "low_price": bz_vwap + by_vwap,
            "close_price": bz_vwap + by_vwap,
            "vwap": bz_vwap + by_vwap,
            "total_quote_vol": [1_000_000.0] * (2 * n_pts),
            "buy_quote_vol": [400_000.0] * (2 * n_pts),
            "sell_quote_vol": [600_000.0] * (2 * n_pts),
            "net_volume_delta": [-200_000.0] * (2 * n_pts),
            "cvd_day": [-200_000.0] * (2 * n_pts),
            "tfi_1m": [-0.2] * (2 * n_pts),
            "trade_count": [100] * (2 * n_pts),
            "event_window": ["40m_cascade_2050_2130"] * (2 * n_pts),
        }
    )
    df_session = pd.DataFrame(
        {
            "bucket_1h": [pd.Timestamp("2025-10-10 20:00:00")],
            "symbol": ["BTCUSDT"],
            "realized_volatility": [0.05],
            "binance_vol_share": [0.5],
            "bybit_vol_share": [0.5],
            "avg_spread_bps": [10.0],
            "max_spread_bps": [25.0],
            "phase": ["2_shock"],
            "session": ["US"],
        }
    )

    df_market.to_parquet(sample_config.mart_dir / "mart_market_1m.parquet", index=False)
    df_cross.to_parquet(sample_config.mart_dir / "mart_cross_venue_1m.parquet", index=False)
    df_session.to_parquet(sample_config.mart_dir / "mart_session_1h.parquet", index=False)

    out_dir = tmp_path / "cli_out"
    # Gọi trực tiếp `run_shock_analysis` kiểm tra lead-lag
    out = run_shock_analysis(sample_config, out_dir)
    ll = pd.read_csv(out.lead_lag_csv)
    peak_row = ll.loc[ll["corr"].abs().idxmax()]
    assert int(peak_row["lag"]) == 1
    assert peak_row["leader"] == "binance"

    # Kiểm tra CLI `analyze` hoạt động với `--config` tùy chỉnh
    import yaml

    base_cfg_data = yaml.safe_load(
        (Path(__file__).resolve().parents[2] / "02. Pipeline ETL" / "config" / "pipeline_config.yaml").read_text(
            encoding="utf-8"
        )
    )
    base_cfg_data["paths"] = {
        "raw_dir": sample_config.raw_dir.as_posix(),
        "staging_dir": sample_config.staging_dir.as_posix(),
        "mart_dir": sample_config.mart_dir.as_posix(),
        "quarantine_dir": sample_config.quarantine_dir.as_posix(),
        "db_path": sample_config.db_path.as_posix(),
    }
    cfg_yaml = tmp_path / "custom_cfg.yaml"
    cfg_yaml.write_text(yaml.safe_dump(base_cfg_data, sort_keys=False), encoding="utf-8")
    rc = cli_main(["--config", str(cfg_yaml), "analyze", "--out-dir", str(tmp_path / "cli_out_2")])
    assert rc == 0
    assert (tmp_path / "cli_out_2" / "shock_analysis_summary.md").exists()
