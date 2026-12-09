import argparse
from dataclasses import replace
from pathlib import Path
import sys
from typing import Sequence

from src.analytics.shock_analysis import run_shock_analysis
from src.bench.runner import run_benchmark_suite
from src.config import load_config
from src.downloader import build_download_plan, download_file
from src.manifest import ManifestStore
from src.pipeline import iter_year_months, run_pipeline
from src.probe import profile_raw_file, render_go_nogo_report
from src.reconcile import run_reconciliation

# Đường dẫn mặc định tới tệp cấu hình YAML của pipeline
DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "config" / "pipeline_config.yaml"


def _cmd_probe(raw_dir: Path, out_md: Path) -> int:
    """Thực thi lệnh `probe`: khảo sát nhanh toàn bộ tệp nén mẫu và xuất báo cáo GO/NO-GO."""
    if not raw_dir.exists():
        print(f"[probe] Không tìm thấy thư mục: {raw_dir}", file=sys.stderr)
        return 1

    profiles = []
    # Quét đệ quy các tệp .zip (Binance) và .csv.gz (Bybit) theo thứ tự tên ổn định
    for path in sorted(raw_dir.rglob("*"), key=lambda p: p.as_posix()):
        if not path.is_file():
            continue
        if path.name.endswith(".zip"):
            profiles.append(profile_raw_file(path, "binance"))
        elif path.name.endswith(".csv.gz"):
            profiles.append(profile_raw_file(path, "bybit"))

    if not profiles:
        print(f"[probe] Không có tệp .zip hoặc .csv.gz nào trong {raw_dir}", file=sys.stderr)
        return 1

    report_path = render_go_nogo_report(profiles, out_md)
    print(f"[probe] Đã xuất báo cáo {len(profiles)} tệp tại: {report_path}")
    return 0


def _cmd_download(
    config_path: Path,
    *,
    from_ym: str,
    to_ym: str,
    symbols: Sequence[str] | None,
) -> int:
    """Thực thi lệnh `download`: lập kế hoạch và tải luồng dữ liệu Binance/Bybit từ nguồn công khai."""
    cfg = load_config(config_path)
    target_symbols = tuple(symbols) if symbols else cfg.symbols
    year_months = iter_year_months(from_ym, to_ym)
    plan = build_download_plan(cfg, target_symbols, year_months)

    downloaded = 0
    for item in plan:
        dest = Path(item["dest_path"])
        if not dest.is_file():
            download_file(item["url"], dest)
            downloaded += 1
        checksum_url = item.get("checksum_url")
        if checksum_url:
            chk_dest = dest.with_name(f"{dest.name}.CHECKSUM")
            if not chk_dest.is_file():
                download_file(checksum_url, chk_dest)

    print(f"[download] Hoàn tất kế hoạch {len(plan)} mục (tải mới {downloaded} tệp).")
    return 0


def _cmd_run(
    config_path: Path,
    *,
    from_ym: str,
    to_ym: str,
    mode: str,
    symbols: Sequence[str] | None,
    skip_mart: bool,
) -> int:
    """Thực thi lệnh `run`: chạy điều phối ETL theo chế độ `incremental` hoặc `full`."""
    cfg = load_config(config_path)
    summary = run_pipeline(
        cfg,
        from_ym=from_ym,
        to_ym=to_ym,
        mode=mode,  # type: ignore[arg-type]
        symbols=symbols,
        skip_mart=skip_mart,
    )

    loaded = sum(1 for o in summary.outcomes if o.action == "loaded")
    skipped = sum(1 for o in summary.outcomes if o.action == "skipped")
    failed = sum(1 for o in summary.outcomes if o.action == "failed")
    print(
        f"[run] run_id={summary.run_id} mode={summary.mode} ok={summary.ok} "
        f"files(loaded={loaded}, skipped={skipped}, failed={failed}) "
        f"elapsed={summary.elapsed_sec:.3f}s"
    )
    for chk in summary.reconciliations:
        state = "PASS" if chk.passed else "FAIL"
        print(f"  - {chk.check_id}: {state} ({chk.detail})")

    return 0 if summary.ok else 1


def _cmd_reconcile(config_path: Path) -> int:
    """Thực thi lệnh `reconcile`: chạy độc lập bộ 5 quy tắc đối soát và trả exit code tương ứng."""
    cfg = load_config(config_path)
    with ManifestStore(cfg.db_path) as store:
        store.init_tables()
        checks = run_reconciliation(cfg, store)

    all_passed = all(c.passed for c in checks)
    for chk in checks:
        state = "PASS" if chk.passed else "FAIL"
        print(f"[reconcile] {chk.check_id}: {state} | violations={chk.violations} | {chk.detail}")
    return 0 if all_passed else 1


def _cmd_bench(
    config_path: Path,
    *,
    repeats: int,
    symbols: Sequence[str] | None,
    raw_dir: Path | None,
    out_dir: Path,
) -> int:
    """Thực thi lệnh `bench`: chạy benchmark đối chứng S1–S4 và xuất CSV/biểu đồ PNG."""
    cfg = load_config(config_path)
    if raw_dir is not None:
        cfg = replace(cfg, raw_dir=raw_dir.resolve())

    target_symbols = tuple(symbols) if symbols else ("BTCUSDT",)
    out_dir_resolved = out_dir.resolve()
    out_csv = out_dir_resolved / "benchmark_results.csv"
    out_chart = out_dir_resolved / "benchmark_comparison.png"
    comp_csv = out_dir_resolved / "compression_benchmark.csv"

    df = run_benchmark_suite(
        cfg,
        repeats=repeats,
        symbols=target_symbols,
        out_csv=out_csv,
        out_chart=out_chart,
        compression_csv=comp_csv,
    )
    print(
        f"[bench] Hoàn tất {len(df)} lượt đo (repeats={repeats}) -> "
        f"{out_csv.name}, {comp_csv.name}, {out_chart.name} tại {out_dir_resolved}"
    )
    return 0


def _cmd_analyze(config_path: Path, *, out_dir: Path) -> int:
    """Thực thi lệnh `analyze`: phân tích định lượng 3 hồi, kiểm định thống kê và xuất báo cáo DA."""
    cfg = load_config(config_path)
    out = run_shock_analysis(cfg, out_dir.resolve())
    print(
        f"[analyze] Hoàn tất phân tích 3 hồi -> "
        f"{out.phase_summary_csv.name}, {out.oct10_windows_csv.name}, "
        f"{out.hypothesis_tests_csv.name}, {out.lead_lag_csv.name}, {out.markdown_summary.name} "
        f"tại {out.markdown_summary.parent}"
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Khởi tạo bộ phân tích tham số dòng lệnh CLI một điểm vào cho pipeline DA-DE01."""
    parser = argparse.ArgumentParser(
        prog="main.py",
        description="CLI điều phối Pipeline ETL Đa sàn Binance & Bybit (DA-DE01)",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Đường dẫn tới tệp cấu hình pipeline_config.yaml",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    # Lệnh con: probe
    p_probe = subparsers.add_parser("probe", help="Khảo sát tệp thô và xuất báo cáo GO/NO-GO")
    p_probe.add_argument("--dir", required=True, type=Path, help="Thư mục chứa tệp .zip / .csv.gz")
    p_probe.add_argument("--out", required=True, type=Path, help="Đường dẫn xuất báo cáo Markdown")

    # Lệnh con: download
    p_dl = subparsers.add_parser("download", help="Tải dữ liệu lịch sử Binance & Bybit")
    p_dl.add_argument("--from", dest="from_ym", required=True, help="Tháng bắt đầu (YYYY-MM)")
    p_dl.add_argument("--to", dest="to_ym", required=True, help="Tháng kết thúc (YYYY-MM)")
    p_dl.add_argument("--symbols", nargs="+", default=None, help="Danh sách cặp giao dịch cần tải")

    # Lệnh con: run
    p_run = subparsers.add_parser("run", help="Chạy pipeline ETL (Ingest -> Mart -> Đối soát)")
    p_run.add_argument("--from", dest="from_ym", required=True, help="Tháng bắt đầu (YYYY-MM)")
    p_run.add_argument("--to", dest="to_ym", required=True, help="Tháng kết thúc (YYYY-MM)")
    p_run.add_argument(
        "--mode",
        choices=("incremental", "full"),
        default="incremental",
        help="Chế độ nạp tăng dần (incremental) hoặc nạp lại toàn phần (full)",
    )
    p_run.add_argument("--symbols", nargs="+", default=None, help="Danh sách cặp giao dịch")
    p_run.add_argument("--skip-mart", action="store_true", help="Bỏ qua bước dựng Data Mart")

    # Lệnh con: reconcile
    subparsers.add_parser("reconcile", help="Chạy đối soát 5 quy tắc trên Staging/Manifest/Mart")

    # Lệnh con: bench
    p_bench = subparsers.add_parser(
        "bench",
        help="Chạy benchmark đối chứng S1–S4 (DuckDB+Parquet vs Pandas+CSV)",
    )
    p_bench.add_argument("--repeats", type=int, default=3, help="Số lần lặp mỗi kịch bản (mặc định 3)")
    p_bench.add_argument("--symbols", nargs="+", default=None, help="Danh sách cặp giao dịch (mặc định BTCUSDT)")
    p_bench.add_argument("--raw-dir", type=Path, default=None, help="Ghi đè thư mục dữ liệu thô đầu vào")
    p_bench.add_argument(
        "--out-dir",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "05. Benchmark và Báo cáo",
        help="Thư mục xuất kết quả CSV và biểu đồ PNG",
    )

    # Lệnh con: analyze
    p_analyze = subparsers.add_parser(
        "analyze",
        help="Phân tích định lượng 3 hồi, kiểm định thống kê & lead-lag từ tầng Mart",
    )
    p_analyze.add_argument(
        "--out-dir",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "05. Benchmark và Báo cáo",
        help="Thư mục xuất các bảng CSV phân tích và báo cáo Markdown",
    )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Điểm vào chính của CLI, trả về mã thoát chuẩn POSIX (`0` thành công, `1` có lỗi)."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "probe":
        return _cmd_probe(args.dir, args.out)
    if args.command == "download":
        return _cmd_download(
            args.config,
            from_ym=args.from_ym,
            to_ym=args.to_ym,
            symbols=args.symbols,
        )
    if args.command == "run":
        return _cmd_run(
            args.config,
            from_ym=args.from_ym,
            to_ym=args.to_ym,
            mode=args.mode,
            symbols=args.symbols,
            skip_mart=args.skip_mart,
        )
    if args.command == "reconcile":
        return _cmd_reconcile(args.config)
    if args.command == "bench":
        return _cmd_bench(
            args.config,
            repeats=args.repeats,
            symbols=args.symbols,
            raw_dir=args.raw_dir,
            out_dir=args.out_dir,
        )
    if args.command == "analyze":
        return _cmd_analyze(args.config, out_dir=args.out_dir)

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
