from dataclasses import dataclass
from pathlib import Path
import yaml


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable configuration for the cross-venue futures ETL pipeline."""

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
    candidate = Path(raw_value)
    return candidate if candidate.is_absolute() else base_dir / candidate


def load_config(config_path: Path, base_dir: Path | None = None) -> PipelineConfig:
    """Load pipeline configuration from YAML and resolve directory paths."""
    resolved_cfg_path = Path(config_path).resolve()
    root_dir = Path(base_dir).resolve() if base_dir is not None else resolved_cfg_path.parents[1]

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
