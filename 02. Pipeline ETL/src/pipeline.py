from dataclasses import dataclass
from pathlib import Path
import shutil
import time
from typing import Literal, Sequence
import uuid

from src.config import PipelineConfig
from src.ingest import IngestOutcome, ingest_single_file, parse_file_metadata
from src.manifest import CompletenessReport, ManifestStore
from src.mart.builder import build_all_marts
from src.reconcile import CheckResult, run_reconciliation


@dataclass(frozen=True)
class PipelineRunSummary:
    """Bản tổng kết toàn bộ một lượt điều phối pipeline ETL (Ingest -> Mart -> Đối soát).

    Thuộc tính:
        run_id: Mã định danh duy nhất của lượt chạy (12 ký tự hex).
        mode: Chế độ chạy `'incremental'` (nạp tăng dần/lũy đẳng) hoặc `'full'` (nạp lại toàn phần).
        outcomes: Danh sách kết quả xử lý từng tệp nguồn (`loaded`, `skipped`, `failed`).
        completeness: Danh sách báo cáo độ đầy đủ theo từng `(venue, symbol, year_month)`.
        mart_counts: Số dòng của 3 bảng Data Mart vừa dựng (rỗng nếu bỏ qua dựng Mart).
        reconciliations: Kết quả 5 quy tắc đối soát tự động sau lượt chạy.
        elapsed_sec: Tổng thời gian thực thi toàn lượt (giây).
    """

    run_id: str
    mode: Literal["incremental", "full"]
    outcomes: list[IngestOutcome]
    completeness: list[CompletenessReport]
    mart_counts: dict[str, int]
    reconciliations: list[CheckResult]
    elapsed_sec: float

    @property
    def ok(self) -> bool:
        """Trả về True chỉ khi không có tệp nào `'failed'` và 100% quy tắc đối soát đều đạt."""
        no_failed = all(o.action != "failed" for o in self.outcomes)
        all_reconciled = all(c.passed for c in self.reconciliations)
        return no_failed and all_reconciled


def iter_year_months(from_ym: str, to_ym: str) -> list[str]:
    """Sinh danh sách các tháng liên tiếp `[from_ym, to_ym]` theo định dạng `YYYY-MM`.

    Tại sao tách thành hàm dùng chung: cả `pipeline.py` và CLI `main.py` (`download`, `run`)
    đều cần chuẩn hóa dải tháng và chặn sớm định dạng sai trước khi đụng tới dữ liệu.
    """
    def _parse(ym: str) -> tuple[int, int]:
        try:
            y_str, m_str = ym.split("-", 1)
            y, m = int(y_str), int(m_str)
            if not (1 <= m <= 12):
                raise ValueError
            return y, m
        except ValueError as exc:
            raise ValueError(f"Định dạng tháng không hợp lệ (cần YYYY-MM): {ym}") from exc

    start_y, start_m = _parse(from_ym)
    end_y, end_m = _parse(to_ym)
    if (start_y, start_m) > (end_y, end_m):
        raise ValueError(f"Tháng bắt đầu ({from_ym}) không được lớn hơn tháng kết thúc ({to_ym})")

    months: list[str] = []
    y, m = start_y, start_m
    while (y, m) <= (end_y, end_m):
        months.append(f"{y:04d}-{m:02d}")
        m += 1
        if m > 12:
            m = 1
            y += 1
    return months


def _discover_raw_files(
    cfg: PipelineConfig,
    target_yms: set[str],
    target_symbols: set[str],
) -> list[Path]:
    """Quét `cfg.raw_dir` tìm các tệp nén `.zip` và `.csv.gz` khớp sàn, cặp giao dịch và kỳ tháng.

    Sắp xếp kết quả theo `(year_month, venue, symbol, period, name)` để đảm bảo thứ tự nạp
    luôn tất định (deterministic) trên mọi hệ điều hành.
    """
    if not cfg.raw_dir.exists():
        return []

    target_venues = set(cfg.venues)
    matched: list[tuple[tuple[str, str, str, str, str], Path]] = []

    for path in cfg.raw_dir.rglob("*"):
        if not path.is_file():
            continue
        name = path.name
        if not (name.endswith(".zip") or name.endswith(".csv.gz")):
            continue
        try:
            venue, symbol, period, ym = parse_file_metadata(path)
        except ValueError:
            # Bỏ qua các tệp phụ trợ không thuộc quy chuẩn đặt tên nguồn
            continue
        if venue in target_venues and symbol in target_symbols and ym in target_yms:
            matched.append(((ym, venue, symbol, period, name), path))

    matched.sort(key=lambda item: item[0])
    return [item[1] for item in matched]


def _marts_exist(cfg: PipelineConfig) -> bool:
    """Kiểm tra cả 3 tệp Data Mart Parquet đầu ra đã tồn tại đầy đủ trong `cfg.mart_dir` chưa."""
    return all(
        (cfg.mart_dir / fname).is_file()
        for fname in ("mart_market_1m.parquet", "mart_cross_venue_1m.parquet", "mart_session_1h.parquet")
    )


def run_pipeline(
    cfg: PipelineConfig,
    *,
    from_ym: str,
    to_ym: str,
    mode: Literal["incremental", "full"] = "incremental",
    symbols: Sequence[str] | None = None,
    skip_mart: bool = False,
) -> PipelineRunSummary:
    """Điều phối trọn vẹn một lượt chạy ETL: Ingest Staging -> Dựng Data Mart -> Kiểm tra & Đối soát.

    Cơ chế hai chế độ:
    - `incremental` (`force=False`): tận dụng `ManifestStore.should_skip` để bỏ qua ngay các tệp
      đã `'loaded'` có SHA-256 không đổi; nếu một tệp ngày Bybit được cập nhật hoặc bổ sung mới,
      chỉ tệp đó được nạp lại và ghi đè đúng `part_{period}.parquet` trong phân vùng tháng.
    - `full` (`force=True`): xóa sạch các phân vùng Staging trong `[from_ym, to_ym]` của các
      `symbols` được chọn để loại bỏ tệp dư thừa cũ rồi nạp lại toàn bộ từ đầu.
    """
    if mode not in ("incremental", "full"):
        raise ValueError(f"Chế độ chạy không hợp lệ (cần 'incremental' hoặc 'full'): {mode}")

    start_time = time.perf_counter()
    run_id = uuid.uuid4().hex[:12]

    target_yms = iter_year_months(from_ym, to_ym)
    target_ym_set = set(target_yms)
    target_symbols = tuple(symbols) if symbols is not None else cfg.symbols
    target_symbol_set = set(target_symbols)

    if mode == "full":
        # Xóa sạch đúng phân vùng Staging thuộc phạm vi [from_ym, to_ym] & symbols được chọn
        for venue in cfg.venues:
            for symbol in target_symbols:
                for ym in target_yms:
                    part_dir = cfg.staging_dir / f"venue={venue}" / f"symbol={symbol}" / f"year_month={ym}"
                    if part_dir.exists():
                        shutil.rmtree(part_dir)
        force_ingest = True
    else:
        force_ingest = False

    raw_files = _discover_raw_files(cfg, target_ym_set, target_symbol_set)

    with ManifestStore(cfg.db_path) as store:
        store.init_tables()

        outcomes = [
            ingest_single_file(cfg, store, file_path, force=force_ingest)
            for file_path in raw_files
        ]

        loaded_count = sum(1 for o in outcomes if o.action == "loaded")
        skipped_count = sum(1 for o in outcomes if o.action == "skipped")
        failed_count = sum(1 for o in outcomes if o.action == "failed")
        rows_loaded = sum(o.valid_rows for o in outcomes if o.action == "loaded")

        # Chỉ dựng lại Mart khi có dữ liệu Staging và (chế độ full, có tệp mới nạp, hoặc chưa có Mart)
        has_staging = any(cfg.staging_dir.glob("venue=*/symbol=*/year_month=*/*.parquet"))
        if not skip_mart and has_staging and (mode == "full" or loaded_count > 0 or not _marts_exist(cfg)):
            mart_counts = build_all_marts(cfg)
        else:
            mart_counts = {}

        completeness = [
            store.check_completeness(venue, symbol, ym)
            for ym in target_yms
            for venue in cfg.venues
            for symbol in target_symbols
        ]

        reconciliations = run_reconciliation(cfg, store)
        elapsed_sec = time.perf_counter() - start_time

        run_ok = (failed_count == 0) and all(c.passed for c in reconciliations)
        store.log_run(
            run_id=run_id,
            mode=mode,
            from_ym=from_ym,
            to_ym=to_ym,
            files_seen=len(outcomes),
            files_loaded=loaded_count,
            files_skipped=skipped_count,
            files_failed=failed_count,
            rows_loaded=rows_loaded,
            status="success" if run_ok else "failed",
            elapsed_sec=elapsed_sec,
        )

    return PipelineRunSummary(
        run_id=run_id,
        mode=mode,
        outcomes=outcomes,
        completeness=completeness,
        mart_counts=mart_counts,
        reconciliations=reconciliations,
        elapsed_sec=elapsed_sec,
    )
