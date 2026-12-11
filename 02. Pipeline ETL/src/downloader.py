import calendar
import os
from pathlib import Path
from typing import Sequence
import uuid

import requests

from src.config import PipelineConfig

# Kích thước khối ghi 1 MB khi tải tệp lớn qua HTTP stream để giữ mức RAM ổn định
_DOWNLOAD_CHUNK_BYTES = 1024 * 1024


def _parse_year_month(year_month: str) -> tuple[int, int]:
    """Phân tách và kiểm tra tính hợp lệ của chuỗi tháng `YYYY-MM`."""
    try:
        year_str, month_str = year_month.split("-", 1)
        year = int(year_str)
        month = int(month_str)
        if not (1 <= month <= 12):
            raise ValueError
    except ValueError as exc:
        raise ValueError(f"Định dạng year_month không hợp lệ (cần YYYY-MM): {year_month}") from exc
    return year, month


def build_download_plan(
    cfg: PipelineConfig,
    symbols: Sequence[str],
    year_months: Sequence[str],
) -> list[dict]:
    """Lập danh sách kế hoạch tải dữ liệu gốc cho từng sàn, cặp giao dịch và kỳ thời gian.

    Tại sao tách riêng kế hoạch Binance (theo tháng) và Bybit (theo ngày):
    - Kho dữ liệu công khai Binance USDⓈ-M Futures cung cấp tệp `aggTrades` gộp theo tháng
      kèm tệp `.CHECKSUM` SHA-256 để đối chiếu tính toàn vẹn.
    - Kho dữ liệu Bybit Linear Perpetual chỉ phát hành tệp `trading` theo từng ngày
      (`YYYY-MM-DD.csv.gz`) và không có tệp checksum đi kèm.
    """
    plan: list[dict] = []

    for ym in year_months:
        year, month = _parse_year_month(ym)
        days_in_month = calendar.monthrange(year, month)[1]

        for symbol in symbols:
            if "binance" in cfg.venues:
                url = cfg.binance_monthly_url.format(symbol=symbol, ym=ym)
                plan.append(
                    {
                        "venue": "binance",
                        "symbol": symbol,
                        "period": ym,
                        "year_month": ym,
                        "url": url,
                        "checksum_url": f"{url}.CHECKSUM",
                        "dest_path": cfg.raw_dir / "binance" / symbol / f"{symbol}-aggTrades-{ym}.zip",
                    }
                )

            if "bybit" in cfg.venues:
                for day in range(1, days_in_month + 1):
                    ymd = f"{year:04d}-{month:02d}-{day:02d}"
                    url = cfg.bybit_daily_url.format(symbol=symbol, ymd=ymd)
                    plan.append(
                        {
                            "venue": "bybit",
                            "symbol": symbol,
                            "period": ymd,
                            "year_month": ym,
                            "url": url,
                            "checksum_url": None,
                            "dest_path": cfg.raw_dir / "bybit" / symbol / f"{symbol}{ymd}.csv.gz",
                        }
                    )

    return plan


def download_file(url: str, dest_path: Path, timeout: int = 60) -> Path:
    """Tải tệp nhị phân theo cơ chế streaming và ghi nguyên tử vào `dest_path`.

    Tại sao tải qua tệp tạm `.tmp` rồi `os.replace`: nếu kết nối mạng bị ngắt giữa chừng,
    tệp đích sẽ không bị ghi dở dang gây hiểu nhầm cho bước kiểm tra manifest/ingest sau đó.
    """
    target = Path(dest_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.parent / f".{target.name}.{uuid.uuid4().hex[:8]}.tmp"

    try:
        with requests.get(url, stream=True, timeout=timeout) as resp:
            resp.raise_for_status()
            with tmp_path.open("wb") as fh:
                for chunk in resp.iter_content(chunk_size=_DOWNLOAD_CHUNK_BYTES):
                    if chunk:
                        fh.write(chunk)
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise

    return target
