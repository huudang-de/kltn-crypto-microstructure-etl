from pathlib import Path
from src.config import load_config
from src.probe import profile_raw_file, render_go_nogo_report


def test_load_config_resolves_paths_and_defaults(tmp_path: Path):
    cfg_file = Path(__file__).resolve().parents[2] / "02. Pipeline ETL" / "config" / "pipeline_config.yaml"
    cfg = load_config(cfg_file, base_dir=tmp_path)
    assert cfg.symbols == ("BTCUSDT", "SOLUSDT")
    assert cfg.taker_fee_bps == 10.5
    assert cfg.staging_dir == tmp_path / "data" / "staging"


def test_profile_binance_and_bybit_files_and_render_report(tmp_path: Path, make_binance_zip, make_bybit_gz):
    bz = make_binance_zip(
        tmp_path / "BTCUSDT-aggTrades-2025-10-10.zip",
        [(101, 121500.0, 0.5, 1, 2, 1760054400023, False),
         (102, 101516.0, 1.2, 3, 4, 1760130900000, True)],
    )
    by = make_bybit_gz(
        tmp_path / "BTCUSDT2025-10-10.csv.gz",
        [(1760054400.055, "BTCUSDT", "Buy", 0.018, 121603.0, "ZeroPlusTick", "uuid-1", 2.18e11, 0.018, 2188.854, 0)],
    )
    p_bz = profile_raw_file(bz, "binance")
    p_by = profile_raw_file(by, "bybit")
    assert p_bz.row_count == 2 and p_bz.detected_ts_unit == "ms" and p_bz.min_ts_utc.startswith("2025-10-10T00:00:00")
    assert p_by.row_count == 1 and p_by.detected_ts_unit == "s_float" and "RPI" in p_by.columns

    out_md = render_go_nogo_report([p_bz, p_by], tmp_path / "go_nogo.md")
    text = out_md.read_text(encoding="utf-8")
    assert "BTCUSDT-aggTrades-2025-10-10.zip" in text and "GO" in text
