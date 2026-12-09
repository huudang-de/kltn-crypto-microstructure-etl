import dataclasses
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pytest

from src.ingest import ingest_single_file
from src.manifest import ManifestStore
from src.mart.builder import build_all_marts


def _ms(year: int, month: int, day: int, hour: int, minute: int, second: int = 0) -> int:
    """Chuyển đổi mốc thời gian UTC sang epoch milliseconds để sinh dữ liệu test chính xác."""
    return int(datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc).timestamp() * 1000)


def test_marts_compute_exact_spread_cvd_and_windows_on_vietnamese_path(
    sample_config, make_binance_zip, make_bybit_gz, tmp_path: Path
):
    """Kiểm chứng toàn diện 3 bảng Mart trên đường dẫn tiếng Việt có dấu và phút chỉ có 1 sàn."""
    vn_root = tmp_path / "Thư mục Tiếng Việt Có Dấu"
    cfg = dataclasses.replace(
        sample_config,
        staging_dir=vn_root / "staging",
        mart_dir=vn_root / "mart",
        quarantine_dir=vn_root / "quarantine",
        db_path=vn_root / "meta.duckdb",
    )
    store = ManifestStore(cfg.db_path)
    store.init_tables()

    # Phút 1 (2025-10-10 21:15:00 UTC -> 1760130900000 ms): cả 2 sàn có giao dịch
    # Binance VWAP = 100000, Bybit VWAP = 100200 -> mid = 100100, spread_bps = 200/100100*1e4 = 19.98002 bps (> 10.5)
    # Phút 2 (21:16:00 UTC -> 1760130960000 ms): chỉ có Binance -> KHÔNG được lọt vào mart_cross_venue_1m
    bz = make_binance_zip(
        tmp_path / "BTCUSDT-aggTrades-2025-10-10.zip",
        [
            (1, 100000.0, 1.0, 1, 1, 1760130900100, True),   # SELL 100,000
            (2, 100000.0, 3.0, 2, 2, 1760130910000, False),  # BUY  300,000 -> TFI = +0.5, net_delta = +200,000
            (3, 99500.0, 1.0, 3, 3, 1760130960100, True),    # Phút 21:16 chỉ có Binance
        ],
    )
    by = make_bybit_gz(
        tmp_path / "BTCUSDT2025-10-10.csv.gz",
        [
            (1760130905.000, "BTCUSDT", "Sell", 2.0, 100200.0, "MinusTick", "u-1", 1.0, 2.0, 200400.0, 0),
        ],
    )
    ingest_single_file(cfg, store, bz)
    ingest_single_file(cfg, store, by)

    counts = build_all_marts(cfg)
    assert counts == {"mart_market_1m": 3, "mart_cross_venue_1m": 1, "mart_session_1h": 1}

    cv_path = (cfg.mart_dir / "mart_cross_venue_1m.parquet").as_posix().replace("'", "''")
    cv = duckdb.sql(
        f"SELECT spread_bps, is_arbitrage_opportunity, is_dislocation_regime, phase, event_window, session "
        f"FROM read_parquet('{cv_path}')"
    ).fetchall()[0]
    assert cv[0] == pytest.approx(200.0 / 100100.0 * 10000.0, rel=1e-5)
    assert cv[1] is True and cv[2] is False
    assert cv[3] == "2_shock" and cv[4] == "40m_cascade_2050_2130" and cv[5] == "Late"

    # Kiểm tra thêm TFI và CVD tích lũy trong mart_market_1m cho Binance
    m1_path = (cfg.mart_dir / "mart_market_1m.parquet").as_posix().replace("'", "''")
    m1_rows = duckdb.sql(
        f"SELECT bucket_1m, vwap, net_volume_delta, cvd_day, tfi_1m, trade_count "
        f"FROM read_parquet('{m1_path}') WHERE venue = 'binance' ORDER BY bucket_1m"
    ).fetchall()
    assert len(m1_rows) == 2
    assert m1_rows[0][1] == pytest.approx(100000.0)
    assert m1_rows[0][2] == pytest.approx(200000.0)
    assert m1_rows[0][3] == pytest.approx(200000.0)
    assert m1_rows[0][4] == pytest.approx(0.5)
    assert m1_rows[0][5] == 2
    # Phút thứ 2: SELL 99,500 -> net_delta = -99,500 -> cvd_day = 200,000 - 99,500 = 100,500
    assert m1_rows[1][2] == pytest.approx(-99500.0)
    assert m1_rows[1][3] == pytest.approx(100500.0)
    assert m1_rows[1][4] == pytest.approx(-1.0)


def test_phase_event_window_and_session_boundaries(
    sample_config, make_binance_zip, make_bybit_gz, tmp_path: Path
):
    """Kiểm tra chính xác các mốc ranh giới của phase, event_window và session theo giờ UTC."""
    store = ManifestStore(sample_config.db_path)
    store.init_tables()

    # Các mốc ranh giới cần kiểm tra trên 2 sàn để xuất hiện trong mart_cross_venue_1m
    test_points = [
        # (năm, tháng, ngày, giờ, phút, expected_phase, expected_event_window, expected_session)
        (2025, 10, 9, 23, 59, "1_normal", "none", "Late"),
        (2025, 10, 10, 0, 0, "2_shock", "pre_tariff", "Asia"),
        (2025, 10, 10, 7, 59, "2_shock", "pre_tariff", "Asia"),
        (2025, 10, 10, 8, 0, "2_shock", "pre_tariff", "Europe"),
        (2025, 10, 10, 12, 59, "2_shock", "pre_tariff", "Europe"),
        (2025, 10, 10, 13, 0, "2_shock", "pre_tariff", "US"),
        (2025, 10, 10, 14, 56, "2_shock", "pre_tariff", "US"),
        (2025, 10, 10, 14, 57, "2_shock", "5h_incubation_1457_2050", "US"),
        (2025, 10, 10, 20, 49, "2_shock", "5h_incubation_1457_2050", "US"),
        (2025, 10, 10, 20, 50, "2_shock", "40m_cascade_2050_2130", "US"),
        (2025, 10, 10, 21, 30, "2_shock", "40m_cascade_2050_2130", "Late"),
        (2025, 10, 10, 21, 31, "2_shock", "post_cascade", "Late"),
        (2025, 10, 12, 23, 59, "2_shock", "none", "Late"),
        (2025, 10, 13, 0, 0, "3_aftershock", "none", "Asia"),
    ]

    # Gom giao dịch theo từng ngày vì tên file nguồn Bybit/Binance gắn theo ngày
    by_day_binance: dict[str, list[tuple]] = {}
    by_day_bybit: dict[str, list[tuple]] = {}
    for idx, (y, m, d, hh, mm, _, _, _) in enumerate(test_points, start=1):
        day_str = f"{y:04d}-{m:02d}-{d:02d}"
        ts_ms = _ms(y, m, d, hh, mm, 5)
        by_day_binance.setdefault(day_str, []).append(
            (idx, 100000.0, 1.0, idx, idx, ts_ms, False)
        )
        by_day_bybit.setdefault(day_str, []).append(
            (ts_ms / 1000.0, "BTCUSDT", "Buy", 1.0, 100000.0, "PlusTick", f"u-{idx}", 1.0, 1.0, 100000.0, 0)
        )

    for day_str, rows in by_day_binance.items():
        bz = make_binance_zip(tmp_path / f"BTCUSDT-aggTrades-{day_str}.zip", rows)
        ingest_single_file(sample_config, store, bz)
    for day_str, rows in by_day_bybit.items():
        by = make_bybit_gz(tmp_path / f"BTCUSDT{day_str}.csv.gz", rows)
        ingest_single_file(sample_config, store, by)

    build_all_marts(sample_config)

    cv_path = (sample_config.mart_dir / "mart_cross_venue_1m.parquet").as_posix().replace("'", "''")
    rows = duckdb.sql(
        f"SELECT bucket_1m, phase, event_window, session FROM read_parquet('{cv_path}') ORDER BY bucket_1m"
    ).fetchall()
    assert len(rows) == len(test_points)

    for actual, (y, m, d, hh, mm, exp_phase, exp_win, exp_sess) in zip(rows, test_points):
        assert actual[1] == exp_phase, f"Sai phase tại {y}-{m:02d}-{d:02d} {hh:02d}:{mm:02d}"
        assert actual[2] == exp_win, f"Sai event_window tại {y}-{m:02d}-{d:02d} {hh:02d}:{mm:02d}"
        assert actual[3] == exp_sess, f"Sai session tại {y}-{m:02d}-{d:02d} {hh:02d}:{mm:02d}"


def test_cvd_day_resets_across_utc_dates_and_dislocation_regime(
    sample_config, make_binance_zip, make_bybit_gz, tmp_path: Path
):
    """Kiểm tra cvd_day tự động reset khi qua ngày UTC mới và cờ is_dislocation_regime (> 20 bps)."""
    store = ManifestStore(sample_config.db_path)
    store.init_tables()

    # Ngày 2025-10-09: +50,000 USD; Ngày 2025-10-10: -20,000 USD -> cvd_day ngày 10/10 phải bắt đầu lại từ -20,000
    bz_09 = make_binance_zip(
        tmp_path / "BTCUSDT-aggTrades-2025-10-09.zip",
        [(1, 100000.0, 0.5, 1, 1, _ms(2025, 10, 9, 23, 59, 10), False)],  # BUY +50,000
    )
    bz_10 = make_binance_zip(
        tmp_path / "BTCUSDT-aggTrades-2025-10-10.zip",
        [(2, 100000.0, 0.2, 2, 2, _ms(2025, 10, 10, 0, 0, 10), True)],  # SELL -20,000
    )
    # Bybit ngày 10/10 giao dịch tại giá 100300 -> mid = 100150, spread_bps = 300/100150*1e4 = 29.955 bps (> 20.0)
    by_10 = make_bybit_gz(
        tmp_path / "BTCUSDT2025-10-10.csv.gz",
        [(_ms(2025, 10, 10, 0, 0, 15) / 1000.0, "BTCUSDT", "Buy", 0.2, 100300.0, "PlusTick", "u-10", 1.0, 0.2, 20060.0, 0)],
    )
    ingest_single_file(sample_config, store, bz_09)
    ingest_single_file(sample_config, store, bz_10)
    ingest_single_file(sample_config, store, by_10)

    build_all_marts(sample_config)

    m1_path = (sample_config.mart_dir / "mart_market_1m.parquet").as_posix().replace("'", "''")
    cvd_rows = duckdb.sql(
        f"SELECT CAST(bucket_1m AS DATE) AS d, cvd_day FROM read_parquet('{m1_path}') "
        f"WHERE venue = 'binance' ORDER BY bucket_1m"
    ).fetchall()
    assert cvd_rows[0][1] == pytest.approx(50000.0)
    assert cvd_rows[1][1] == pytest.approx(-20000.0)

    cv_path = (sample_config.mart_dir / "mart_cross_venue_1m.parquet").as_posix().replace("'", "''")
    is_arb, is_disloc = duckdb.sql(
        f"SELECT is_arbitrage_opportunity, is_dislocation_regime FROM read_parquet('{cv_path}')"
    ).fetchall()[0]
    assert is_arb is True
    assert is_disloc is True


def test_realized_volatility_with_multiple_5m_buckets_and_single_bucket_fallback(
    sample_config, make_binance_zip, tmp_path: Path
):
    """Kiểm tra realized_volatility với nhiều khung 5m và trường hợp < 1 lợi suất trả về 0.0."""
    import math

    store = ManifestStore(sample_config.db_path)
    store.init_tables()

    # Giờ 01:00 UTC chỉ có 1 khung 5m -> không có lợi suất r_5m nào -> realized_volatility = 0.0
    # Giờ 02:00 UTC có 2 khung 5m (02:00 giá 100, 02:05 giá 102) -> có 2 lợi suất (từ 01:00->02:00 và 02:00->02:05)
    bz = make_binance_zip(
        tmp_path / "SOLUSDT-aggTrades-2025-10-10.zip",
        [
            (1, 100.0, 10.0, 1, 1, _ms(2025, 10, 10, 1, 0, 10), False),   # 01:00 -> P0 = 100
            (2, 100.0, 10.0, 2, 2, _ms(2025, 10, 10, 2, 0, 10), False),   # 02:00 -> P1 = 100 (r1 = 0)
            (3, 102.0, 10.0, 3, 3, _ms(2025, 10, 10, 2, 5, 10), False),   # 02:05 -> P2 = 102 (r2 = ln(102/100))
        ],
    )
    ingest_single_file(sample_config, store, bz)

    build_all_marts(sample_config)

    h1_path = (sample_config.mart_dir / "mart_session_1h.parquet").as_posix().replace("'", "''")
    rows = duckdb.sql(
        f"SELECT bucket_1h, realized_volatility, binance_vol_share, bybit_vol_share, avg_spread_bps, max_spread_bps "
        f"FROM read_parquet('{h1_path}') ORDER BY bucket_1h"
    ).fetchall()
    assert len(rows) == 2

    # Giờ 01:00: < 1 lợi suất -> realized_volatility = 0.0, chỉ có Binance nên share = 1.0 / 0.0, spread = NULL
    assert rows[0][1] == pytest.approx(0.0)
    assert rows[0][2] == pytest.approx(1.0)
    assert rows[0][3] == pytest.approx(0.0)
    assert rows[0][4] is None and rows[0][5] is None

    # Giờ 02:00: sqrt(0^2 + ln(1.02)^2) = ln(1.02)
    expected_rv = abs(math.log(102.0 / 100.0))
    assert rows[1][1] == pytest.approx(expected_rv, rel=1e-6)
