from dataclasses import dataclass
from pathlib import Path
import yaml


@dataclass(frozen=True)
class PipelineConfig:
    """Cấu hình bất biến (immutable) cho toàn bộ pipeline ETL đa sàn Binance & Bybit.

    Thuộc tính:
        raw_dir: Thư mục chứa dữ liệu nén thô tải từ sàn (.zip / .csv.gz).
        staging_dir: Thư mục chứa Parquet đã chuẩn hóa theo Canonical Schema, phân vùng venue/symbol/year_month.
        mart_dir: Thư mục chứa 3 bảng Data Mart Parquet tinh gọn phục vụ Power BI.
        quarantine_dir: Thư mục cách ly các bản ghi vi phạm quy tắc chất lượng dữ liệu (DQ).
        db_path: Đường dẫn file DuckDB lưu metadata (etl_manifest, run_log, đối soát).
        symbols: Danh sách cặp giao dịch trong phạm vi (BTCUSDT, SOLUSDT).
        venues: Danh sách sàn giao dịch (binance, bybit).
        taker_fee_bps: Ngưỡng tổng phí taker hai chân (mặc định 10.5 bps) để xác định cơ hội arbitrage.
        dislocation_bps: Ngưỡng chênh lệch cảnh báo tắc nghẽn thanh khoản liên sàn (mặc định 20.0 bps).
        binance_monthly_url: Mẫu URL tải file aggTrades đóng gói theo tháng của Binance USDⓈ-M Futures.
        binance_daily_url: Mẫu URL tải file aggTrades đóng gói theo ngày của Binance USDⓈ-M Futures.
        bybit_daily_url: Mẫu URL tải file trading đóng gói theo ngày của Bybit Linear Perpetual.
    """

    raw_dir: Path
    staging_dir: Path
    mart_dir: Path
    quarantine_dir: Path
    db_path: Path
    symbols: tuple[str, ...]
    venues: tuple[str, ...]
    taker_fee_bps: float
    dislocation_bps: float
    binance_monthly_url: str
    binance_daily_url: str
    bybit_daily_url: str


def _resolve_path(raw_value: str | Path, base_dir: Path) -> Path:
    """Chuyển đổi đường dẫn tương đối trong YAML thành đường dẫn tuyệt đối dựa trên base_dir."""
    candidate = Path(raw_value)
    return candidate if candidate.is_absolute() else base_dir / candidate


def load_config(config_path: Path, base_dir: Path | None = None) -> PipelineConfig:
    """Đọc file cấu hình YAML và phân giải toàn bộ đường dẫn thư mục làm việc.

    Nếu không truyền `base_dir`, thư mục gốc mặc định được suy ra là cấp cha của thư mục `config/`
    (tức `02. Pipeline ETL/`), giúp mã nguồn chạy độc lập dù đặt ở bất kỳ ổ đĩa nào.
    """
    resolved_cfg_path = Path(config_path).resolve()
    root_dir = Path(base_dir).resolve() if base_dir is not None else resolved_cfg_path.parents[1]

    # Mở file cấu hình với UTF-8 để hỗ trợ đường dẫn/comment tiếng Việt trên Windows
    with resolved_cfg_path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)

    paths = data["paths"]
    scope = data["scope"]
    thresholds = data["thresholds"]
    sources = data["sources"]

    return PipelineConfig(
        raw_dir=_resolve_path(paths["raw_dir"], root_dir),
        staging_dir=_resolve_path(paths["staging_dir"], root_dir),
        mart_dir=_resolve_path(paths["mart_dir"], root_dir),
        quarantine_dir=_resolve_path(paths["quarantine_dir"], root_dir),
        db_path=_resolve_path(paths["db_path"], root_dir),
        symbols=tuple(scope["symbols"]),
        venues=tuple(scope["venues"]),
        taker_fee_bps=float(thresholds["taker_fee_bps"]),
        dislocation_bps=float(thresholds["dislocation_bps"]),
        binance_monthly_url=str(sources["binance_monthly_url"]),
        binance_daily_url=str(sources["binance_daily_url"]),
        bybit_daily_url=str(sources["bybit_daily_url"]),
    )
