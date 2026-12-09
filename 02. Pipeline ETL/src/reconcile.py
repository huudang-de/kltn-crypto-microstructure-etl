from dataclasses import dataclass
from pathlib import Path

import duckdb

from src.config import PipelineConfig
from src.manifest import ManifestStore


@dataclass(frozen=True)
class CheckResult:
    """Kết quả kiểm tra một quy tắc đối soát tự động sau khi chạy pipeline ETL.

    Thuộc tính:
        check_id: Mã định danh quy tắc kiểm thử (`TC-SIT-002`, `TC-REC-001`..`TC-REC-004`).
        passed: Cờ cho biết quy tắc đạt 100% (True) hay phát hiện vi phạm (False).
        violations: Số lượng bản ghi/nhóm vi phạm hoặc độ lệch tuyệt đối quy đổi nguyên.
        detail: Chuỗi mô tả chi tiết số liệu thực tế phục vụ truy vết và báo cáo.
    """

    check_id: str
    passed: bool
    violations: int
    detail: str


def _sql_path(path: Path) -> str:
    """Chuẩn hóa đường dẫn sang POSIX và thoát dấu nháy đơn để an toàn trong SQL DuckDB trên Windows."""
    return path.as_posix().replace("'", "''")


def run_reconciliation(cfg: PipelineConfig, store: ManifestStore) -> list[CheckResult]:
    """Thực thi đồng bộ 5 quy tắc đối soát chất lượng & bảo toàn số liệu trên Staging, Manifest và Mart.

    Tại sao cần chạy đủ 5 quy tắc sau mỗi lượt ETL:
    - `TC-SIT-002`: Đảm bảo khóa duy nhất `(venue, symbol, trade_id)` không bị trùng lặp do nạp đè sai.
    - `TC-REC-001`: Khớp tổng số dòng đã ghi nhận `'loaded'` trong `etl_manifest` với thực tế tầng Staging.
    - `TC-REC-002`: Bảo toàn tổng khối lượng giao dịch quy đổi USDT (`quote_volume` vs `total_quote_vol`)
      với sai số dấu phẩy động cho phép tối đa `1e-2` cho từng `(venue, symbol)`.
    - `TC-REC-003`: Kiểm tra tính nhất quán giá (`low_price <= vwap <= high_price`) trên 100% dòng Mart 1m.
    - `TC-REC-004`: Kiểm tra chỉ số mất cân bằng dòng lệnh `tfi_1m` nằm trọn trong `[-1.000001, 1.000001]`.
    """
    staging_files = list(cfg.staging_dir.glob("venue=*/symbol=*/year_month=*/*.parquet"))
    mart_1m_path = cfg.mart_dir / "mart_market_1m.parquet"

    has_staging = len(staging_files) > 0
    has_mart = mart_1m_path.is_file()

    staging_glob = f"{_sql_path(cfg.staging_dir)}/venue=*/symbol=*/year_month=*/*.parquet"
    mart_1m_sql = _sql_path(mart_1m_path)

    # Truy vấn tổng số dòng đã 'loaded' từ bảng etl_manifest qua kết nối hiện tại của store
    with store._connection() as m_conn:
        manifest_row = m_conn.execute(
            "SELECT COALESCE(SUM(row_count), 0) FROM etl_manifest WHERE status = 'loaded'"
        ).fetchone()
        manifest_rows = int(manifest_row[0]) if manifest_row else 0

    conn = duckdb.connect(":memory:")
    try:
        conn.execute("SET TimeZone = 'UTC'")

        # 1. TC-SIT-002 & thống kê nền tầng Staging
        if not has_staging:
            staging_rows = 0
            dup_violations = 0
            tc_sit_002 = CheckResult(
                check_id="TC-SIT-002",
                passed=True,
                violations=0,
                detail="staging_empty(rows=0)",
            )
        else:
            staging_rows = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM read_parquet('{staging_glob}', hive_partitioning=false)"
                ).fetchone()[0]
            )
            dup_violations = int(
                conn.execute(
                    f"""
                    SELECT COALESCE(SUM(cnt - 1), 0)
                    FROM (
                        SELECT COUNT(*) AS cnt
                        FROM read_parquet('{staging_glob}', hive_partitioning=false)
                        GROUP BY venue, symbol, trade_id
                        HAVING COUNT(*) > 1
                    )
                    """
                ).fetchone()[0]
            )
            tc_sit_002 = CheckResult(
                check_id="TC-SIT-002",
                passed=(dup_violations == 0),
                violations=dup_violations,
                detail=f"staging_rows={staging_rows}, duplicate_rows={dup_violations}",
            )

        # 2. TC-REC-001: Tổng dòng etl_manifest (status='loaded') == COUNT(*) tầng Staging
        rec_001_diff = abs(manifest_rows - staging_rows)
        tc_rec_001 = CheckResult(
            check_id="TC-REC-001",
            passed=(rec_001_diff == 0),
            violations=rec_001_diff,
            detail=f"manifest_rows={manifest_rows}, staging_rows={staging_rows}, diff={rec_001_diff}",
        )

        # 3. TC-REC-002: Bảo toàn quote_volume giữa Staging và mart_market_1m theo từng (venue, symbol)
        if not has_staging and not has_mart:
            tc_rec_002 = CheckResult(
                check_id="TC-REC-002",
                passed=True,
                violations=0,
                detail="staging_and_mart_empty(max_diff=0.000000)",
            )
        elif has_staging and not has_mart:
            # Nếu staging có dữ liệu mà mart chưa dựng -> báo lỗi thiếu mart (trừ trường hợp staging 0 dòng)
            missing_viol = 1 if staging_rows > 0 else 0
            tc_rec_002 = CheckResult(
                check_id="TC-REC-002",
                passed=(missing_viol == 0),
                violations=missing_viol,
                detail=f"mart_missing(staging_rows={staging_rows})",
            )
        else:
            if has_staging:
                rec_002_rows = conn.execute(
                    f"""
                    WITH stg AS (
                        SELECT venue, symbol, SUM(quote_volume) AS stg_vol
                        FROM read_parquet('{staging_glob}', hive_partitioning=false)
                        GROUP BY 1, 2
                    ),
                    mrt AS (
                        SELECT venue, symbol, SUM(total_quote_vol) AS mrt_vol
                        FROM read_parquet('{mart_1m_sql}')
                        GROUP BY 1, 2
                    )
                    SELECT
                        COALESCE(stg.venue, mrt.venue) AS venue,
                        COALESCE(stg.symbol, mrt.symbol) AS symbol,
                        COALESCE(stg.stg_vol, 0.0) AS stg_vol,
                        COALESCE(mrt.mrt_vol, 0.0) AS mrt_vol,
                        ABS(COALESCE(stg.stg_vol, 0.0) - COALESCE(mrt.mrt_vol, 0.0)) AS abs_diff
                    FROM stg
                    FULL OUTER JOIN mrt
                        ON stg.venue = mrt.venue AND stg.symbol = mrt.symbol
                    """
                ).fetchall()
            else:
                rec_002_rows = conn.execute(
                    f"""
                    SELECT
                        venue,
                        symbol,
                        0.0 AS stg_vol,
                        COALESCE(SUM(total_quote_vol), 0.0) AS mrt_vol,
                        ABS(COALESCE(SUM(total_quote_vol), 0.0)) AS abs_diff
                    FROM read_parquet('{mart_1m_sql}')
                    GROUP BY 1, 2
                    """
                ).fetchall()

            # Kết hợp ngưỡng tuyệt đối 1e-2 cho tập nhỏ và ngưỡng tương đối 1e-11 cho tập hàng nghìn tỷ USDT
            # (trên 517,9 triệu dòng thật, sai số làm tròn IEEE-754 DOUBLE ~10^-13 có thể đạt ~0.23 USDT).
            bad_pairs = [
                r
                for r in rec_002_rows
                if float(r[4]) > max(1e-2, max(abs(float(r[2])), abs(float(r[3]))) * 1e-11)
            ]
            max_diff = max((float(r[4]) for r in rec_002_rows), default=0.0)
            tc_rec_002 = CheckResult(
                check_id="TC-REC-002",
                passed=(len(bad_pairs) == 0),
                violations=len(bad_pairs),
                detail=f"pairs_checked={len(rec_002_rows)}, max_diff={max_diff:.6f}",
            )

        # 4 & 5. TC-REC-003 & TC-REC-004 trên bảng mart_market_1m
        if not has_mart:
            mart_missing = 1 if staging_rows > 0 else 0
            tc_rec_003 = CheckResult(
                check_id="TC-REC-003",
                passed=(mart_missing == 0),
                violations=mart_missing,
                detail="mart_empty_or_missing",
            )
            tc_rec_004 = CheckResult(
                check_id="TC-REC-004",
                passed=(mart_missing == 0),
                violations=mart_missing,
                detail="mart_empty_or_missing",
            )
        else:
            mart_counts = conn.execute(
                f"""
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(*) FILTER (
                        WHERE vwap IS NULL
                           OR vwap < (low_price - 1e-9)
                           OR vwap > (high_price + 1e-9)
                    ) AS vwap_violations,
                    COUNT(*) FILTER (
                        WHERE tfi_1m IS NULL
                           OR tfi_1m < -1.000001
                           OR tfi_1m > 1.000001
                    ) AS tfi_violations
                FROM read_parquet('{mart_1m_sql}')
                """
            ).fetchone()
            mart_rows = int(mart_counts[0])
            vwap_violations = int(mart_counts[1])
            tfi_violations = int(mart_counts[2])

            tc_rec_003 = CheckResult(
                check_id="TC-REC-003",
                passed=(vwap_violations == 0),
                violations=vwap_violations,
                detail=f"mart_rows={mart_rows}, vwap_violations={vwap_violations}",
            )
            tc_rec_004 = CheckResult(
                check_id="TC-REC-004",
                passed=(tfi_violations == 0),
                violations=tfi_violations,
                detail=f"mart_rows={mart_rows}, tfi_violations={tfi_violations}",
            )

        return [tc_sit_002, tc_rec_001, tc_rec_002, tc_rec_003, tc_rec_004]
    finally:
        conn.close()
