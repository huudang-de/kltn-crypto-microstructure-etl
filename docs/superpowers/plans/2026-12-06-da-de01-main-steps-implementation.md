# Kế hoạch Triển khai Hệ thống Tích hợp Dữ liệu Đa sàn & Phân tích Vi cấu trúc (DA-DE01)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Triển khai trọn vẹn 8 bước chính trong Mục 6 của Đề cương Khóa luận — từ khảo sát dữ liệu mẫu, nạp – kiểm tra – cách ly lỗi – chuẩn hóa Parquet phân vùng bằng DuckDB, nạp tăng dần lũy đẳng có đối soát, kiểm thử 6 kịch bản lỗi, benchmark đối chứng đến tính toán bộ chỉ số vi cấu trúc thị trường quanh cú sốc thanh lý 10/10/2025 phục vụ Power BI.

**Architecture:** Toàn bộ mã nguồn đặt trong `02. Pipeline ETL/`, dùng **DuckDB + Parquet (ZSTD)** làm động cơ xử lý theo luồng (streaming) và lưu trạng thái ACID (`etl_manifest`, `run_log`, `reconciliation_log`) trong một file `metadata.duckdb` duy nhất để tránh làm phình hệ thống. Mỗi tệp nguồn (Binance đóng gói theo tháng hoặc ngày, Bybit đóng gói theo ngày) được kiểm tra mã băm `SHA-256`, lọc tách bản ghi vi phạm sang `data/quarantine/`, và ghi nguyên tử (atomic temp-file replace) thành `part_<period>.parquet` bên trong phân vùng `venue=.../symbol=.../year_month=.../`, sau đó tổng hợp thành 3 file Parquet tầng Mart cho Power BI Desktop đọc trực tiếp.

**Tech Stack:** Python 3.11+, DuckDB >= 1.1, Polars >= 1.0, PyArrow >= 16.0, Pandas >= 2.2 (chỉ dùng cho baseline đối chứng), SciPy >= 1.13 (kiểm định Kruskal-Wallis & Mann-Whitney U), Matplotlib >= 3.8, Requests, Psutil, Pytest >= 8.0, PowerShell (Windows).

**Spec:**

- Đề cương chính: `01. Tài liệu và Thiết kế/01. BRD & Đề cương/De_Cuong_Khoa_Luan.docx` (Mục 4, 5, 6, 7)
- Từ điển dữ liệu: `01. Tài liệu và Thiết kế/02. Data Dictionary/Canonical_Data_Dictionary.md`
- Ma trận kiểm thử & SQL đối soát: `03. Kiểm thử và Đối soát/01. Test Cases/ETL_and_Mart_TestCases.md`, `03. Kiểm thử và Đối soát/02. SQL đối soát/SIT_and_Reconciliation_Queries.sql`
- Từ điển DAX Power BI: `04. Phân tích và Dashboard/02. DAX & Metrics Dictionary/PowerBI_DAX_Dictionary.md`

## Global Constraints

- Thư mục gốc dự án (`PROJECT_ROOT`): `d:\Đại học\KHÓA LUẬN TỐT NGHIỆP\Dự án`. Thư mục mã nguồn pipeline (`PIPELINE_ROOT`): `02. Pipeline ETL/`.
- Phạm vi dữ liệu chuẩn: 2 sàn `binance` (USDⓈ-M Futures `aggTrades`) và `bybit` (Linear Perpetual `trading`), 2 cặp `BTCUSDT` và `SOLUSDT`, 3 tháng `2025-09`, `2025-10`, `2025-11` (`market_type = 'perp_usdt'`).
- Không commit dữ liệu thật (`data/raw/**`, `data/staging/**`, `data/mart/**`, `data/quarantine/**`, `*.duckdb`, `venv/`). Mọi unit/integration test trong pytest chỉ dùng fixture mô phỏng sinh tự động trong `tmp_path`.
- Múi giờ bắt buộc là **UTC** (`TIMESTAMP_MS` hoặc epoch milliseconds ở tầng xử lý); tuyệt đối không quy đổi sang giờ địa phương của máy chạy.
- Quy ước nhãn giai đoạn (`phase`): `'1_normal'` (`< 2025-10-10 00:00:00 UTC`), `'2_shock'` (`2025-10-10 00:00:00` đến `2025-10-12 23:59:59.999 UTC`), `'3_aftershock'` (`>= 2025-10-13 00:00:00 UTC`).
- Quy ước nhãn cửa sổ sự kiện ngày 10/10/2025 (`event_window`): `'pre_tariff'` (`00:00`–`14:56 UTC`), `'5h_incubation_1457_2050'` (`14:57`–`20:49 UTC`), `'40m_cascade_2050_2130'` (`20:50`–`21:30 UTC`), `'post_cascade'` (`21:31`–`23:59 UTC`), các ngày khác gán `'none'`.
- Quy ước phiên giao dịch (`session` theo giờ UTC): `'Asia'` (`00`–`07`), `'Europe'` (`08`–`12`), `'US'` (`13`–`20`), `'Late'` (`21`–`23`).
- Ngưỡng phí cơ sở cho cơ hội arbitrage: `10.5` bps (`is_arbitrage_opportunity = ABS(spread_bps) > 10.5`); ngưỡng tắc nghẽn thanh khoản: `20.0` bps (`is_dislocation_regime = ABS(spread_bps) > 20.0`).
- **Quy chuẩn chú thích mã nguồn:** Toàn bộ docstring và inline comment trong mã nguồn Python (`src/` và bộ test) bắt buộc viết bằng **tiếng Việt chi tiết**, giải thích rõ *tại sao* (ý nghĩa nghiệp vụ/kỹ thuật) và *như thế nào* (thuật toán, xử lý biên).
- **Cổng kiểm định hiệu năng & thống kê thực tế sau mỗi Task (Per-Task Performance Gate):** Một Task không được coi là hoàn thành nếu chỉ dừng ở `pytest` trên vài dòng giả lập. Cuối mỗi Task bắt buộc chạy kịch bản đo hiệu năng định lượng trên dữ liệu quy mô lớn (ưu tiên file mẫu thật ngày `2025-10-10` — `4.324.091` dòng, hoặc dữ liệu nén sinh tự động `>= 1.000.000` dòng khi chạy offline), đo `elapsed_sec`, `throughput (rows/s)`, `peak_rss_delta_mb` (`psutil` lấy mẫu 25 ms), dung lượng đầu ra và **in rõ các con số thống kê kết quả đầu ra** vào sổ nhật ký chung `05. Benchmark và Báo cáo/per_task_perf_log.md`.

## Review Focus

1. **Sai số dấu phẩy động khi đổi timestamp giây của Bybit sang mili giây** (`int(1760054400.055 * 1000)` trong IEEE-754 ra `1760054400054` thay vì `1760054400055`): Phải dùng `ROUND(timestamp * 1000)::BIGINT` trong SQL/biểu thức chuyển đổi. Kiểm thử ghim tại **Task 3**.
2. **Dữ liệu thực tế Bybit 2025 xuất hiện thêm cột `RPI` (11 cột) và một số tệp lịch sử Binance không có dòng tiêu đề (headerless)**: Bộ đọc phải chỉ kiểm tra sự tồn tại của tập cột bắt buộc (bỏ qua cột thừa như `RPI`) và tự phát hiện file CSV Binance có hay không có dòng header. Kiểm thử ghim tại **Task 3**.
3. **Đường dẫn Windows có dấu tiếng Việt và khoảng trắng (`d:\Đại học\KHÓA LUẬN TỐT NGHIỆP\Dự án\...`)**: Mọi đường dẫn truyền vào DuckDB phải chuẩn hóa qua `Path.as_posix()` và escape dấu nháy đơn. Kiểm thử ghim tại **Task 4**.
4. **Ghi đè phân vùng khi trộn tệp tháng (Binance) và tệp ngày (Bybit)**: Mỗi tệp nguồn phải xuất ra `part_{period}.parquet` bên trong `venue={venue}/symbol={symbol}/year_month={YYYY-MM}/` (`period='2025-10'` hoặc `'2025-10-10'`), để khi tải lại 1 ngày Bybit (`S4`) chỉ ghi đè đúng ngày đó mà không xóa mất 30 ngày còn lại trong tháng. Kiểm thử ghim tại **Task 5** và **Task 7**.
5. **Phút chỉ có 1 sàn giao dịch hoặc mẫu số bằng 0**: `mart_cross_venue_1m` chỉ giữ những phút cả 2 sàn đều có giao dịch (`INNER JOIN`), `tfi_1m` dùng `NULLIF(buy_quote_vol + sell_quote_vol, 0)`, và `realized_volatility` trả về `0.0` khi số lợi suất 5 phút trong giờ `< 1`. Kiểm thử ghim tại **Task 4**.

---

## Sơ đồ Cấu trúc Tệp tin Mã nguồn Sẽ Tạo

```text
d:\Đại học\KHÓA LUẬN TỐT NGHIỆP\Dự án\
├── 02. Pipeline ETL/
│   ├── config/
│   │   └── pipeline_config.yaml          # Khai báo URL mẫu, cặp tiền, ngưỡng phí, quy tắc phiên/hồi
│   ├── src/
│   │   ├── __init__.py
│   │   ├── config.py                     # Đọc YAML thành dataclass PipelineConfig, chuẩn hóa Path
│   │   ├── probe.py                      # Bước 1: Khảo sát file thô & xuất báo cáo GO/NO-GO
│   │   ├── perf_gate.py                  # Tiện ích đo thời gian, Peak RSS (psutil 25ms) & ghi per_task_perf_log.md
│   │   ├── manifest.py                   # Bước 2: SHA-256, .CHECKSUM, DuckDB etl_manifest & completeness
│   │   ├── downloader.py                 # Bước 3: Tải streaming HTTP từ Binance & Bybit
│   │   ├── ingest.py                     # Bước 3 & 4: Validate, tách quarantine, chuẩn hóa & ghi Parquet nguyên tử
│   │   ├── mart/
│   │   │   ├── __init__.py
│   │   │   └── builder.py                # Bước 4: Dựng mart_market_1m, mart_cross_venue_1m, mart_session_1h
│   │   ├── reconcile.py                  # Bước 5: Đối soát dòng & tổng quote_volume Raw-Staging-Mart
│   │   ├── pipeline.py                   # Bước 5: Điều phối nạp tăng dần / full reload nhiều tháng
│   │   ├── bench/
│   │   │   ├── __init__.py
│   │   │   ├── baseline_pandas.py        # Bước 7: Phương án cơ sở Full Reload + CSV + Pandas
│   │   │   └── runner.py                 # Bước 7: Chạy S1–S4 × 3 lần lặp, đo RAM/thời gian/nén & vẽ biểu đồ
│   │   └── analytics/
│   │       ├── __init__.py
│   │       └── shock_analysis.py         # Bước 8: Thống kê 3 hồi, cửa sổ 10/10, Kruskal-Wallis, Lead-Lag
│   ├── main.py                           # CLI một lệnh (probe, download, run, build-mart, reconcile, bench, analyze)
│   ├── requirements.txt
│   └── pytest.ini
├── 03. Kiểm thử và Đối soát/
│   └── 03. Pytest suites/
│       ├── conftest.py                   # Bộ sinh dữ liệu mẫu ZIP/GZ mô phỏng giống thật 100%
│       ├── test_step1_probe.py
│       ├── test_step2_manifest.py
│       ├── test_step3_ingest_validate.py
│       ├── test_step4_mart.py
│       ├── test_step5_incremental_reconcile.py
│       ├── test_step6_fault_injection.py # Kiểm thử 6 kịch bản lỗi ETL-01..ETL-06
│       ├── test_step7_benchmark.py
│       └── test_step8_shock_analysis.py
├── scripts/
│   └── clean_rerun.ps1                   # Script tái lập toàn bộ trên môi trường sạch (Tuần 7)
└── README.md                             # Tài liệu hướng dẫn vận hành & kết nối Power BI
```

## Ánh xạ Task ↔ Mục 6 ("Các bước triển khai chính") trong Đề cương

| Bước trong Đề cương                                  | Task trong Kế hoạch | Đầu ra kiểm chứng được                                                                                        |
| ---------------------------------------------------------- | --------------------- | -------------------------------------------------------------------------------------------------------------------- |
| **Bước 1** – Chốt phạm vi & tải thử           | **Task 1**      | Cấu hình YAML + bộ sinh fixture + `probe` xuất báo cáo hồ sơ dữ liệu mẫu GO/NO-GO                       |
| **Bước 2** – Data Dictionary & manifest           | **Task 2**      | `ManifestStore` trên DuckDB (`etl_manifest`, `run_log`), kiểm tra SHA-256 / `.CHECKSUM` & `completeness` |
| **Bước 3** – Ingest & Validate                    | **Task 3**      | Tải file + đọc streaming ZIP/GZ, lọc 5 rule DQ sang `quarantine/`, ghi Parquet chuẩn hóa nguyên tử         |
| **Bước 4** – Staging & Mart                       | **Task 4**      | 3 file Parquet tầng Mart (`mart_market_1m`, `mart_cross_venue_1m`, `mart_session_1h`)                         |
| **Bước 5** – Incremental, Idempotency & Reconcile | **Task 5**      | `run_pipeline` (`incremental`/`full`), đối soát `TC-REC-001..005`, CLI một lệnh `main.py`             |
| **Bước 6** – Kiểm thử lỗi có kiểm soát      | **Task 6**      | Bộ test tự động 6 ca lỗi `ETL-01`..`ETL-06` + báo cáo `test_report.md`                                  |
| **Bước 7** – Benchmark có đối chứng           | **Task 7**      | Kịch bản `S1`–`S4` so sánh `DuckDB+Parquet` vs `Pandas+CSV` + biểu đồ hiệu năng                     |
| **Bước 8** – Phân tích DA & bàn giao Power BI  | **Task 8**      | Bảng kết quả 3 hồi, cửa sổ 10/10, kiểm định thống kê, Lead–Lag, `README.md` & `clean_rerun.ps1`      |

---

### Task 1: Bước 1 – Khởi tạo cấu hình dự án, Fixture mô phỏng & Module khảo sát dữ liệu mẫu (`probe.py`)

**Files:**

- Create: `02. Pipeline ETL/requirements.txt`
- Create: `02. Pipeline ETL/pytest.ini`
- Create: `02. Pipeline ETL/.gitignore`bnj 
- Create: `02. Pipeline ETL/config/pipeline_config.yaml`
- Create: `02. Pipeline ETL/src/__init__.py`
- Create: `02. Pipeline ETL/src/config.py`
- Create: `02. Pipeline ETL/src/probe.py`
- Create: `03. Kiểm thử và Đối soát/03. Pytest suites/conftest.py`
- Test: `03. Kiểm thử và Đối soát/03. Pytest suites/test_step1_probe.py`

**Interfaces:**

- Produces in `src/config.py`:
  ```python
  @dataclass(frozen=True)
  class PipelineConfig:
      raw_dir: Path
      staging_dir: Path
      mart_dir: Path
      quarantine_dir: Path
      db_path: Path
      symbols: tuple[str, ...]               # ("BTCUSDT", "SOLUSDT")
      venues: tuple[str, ...]                # ("binance", "bybit")
      taker_fee_bps: float                   # 10.5
      dislocation_bps: float                 # 20.0
      binance_monthly_url: str               # "https://data.binance.vision/data/futures/um/monthly/aggTrades/{symbol}/{symbol}-aggTrades-{ym}.zip"
      binance_daily_url: str                 # "https://data.binance.vision/data/futures/um/daily/aggTrades/{symbol}/{symbol}-aggTrades-{ymd}.zip"
      bybit_daily_url: str                   # "https://public.bybit.com/trading/{symbol}/{symbol}{ymd}.csv.gz"

  def load_config(config_path: Path, base_dir: Path | None = None) -> PipelineConfig: ...
  ```
- Produces in `conftest.py`:
  - `make_binance_zip(dest: Path, rows: list[tuple], include_header: bool = True, write_checksum: bool = False) -> Path` (cột chuẩn: `agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker`)
  - `make_bybit_gz(dest: Path, rows: list[tuple], extra_rpi_col: bool = True, rename_col: dict[str, str] | None = None) -> Path` (cột chuẩn 11 cột thực tế gồm cả `RPI`)
  - Fixture `sample_config(tmp_path) -> PipelineConfig`
- Produces in `src/probe.py`:
  ```python
  @dataclass(frozen=True)
  class FileProfile:
      file_name: str; venue: str; compressed_bytes: int; row_count: int
      columns: list[str]; min_ts_utc: str; max_ts_utc: str; detected_ts_unit: str

  def profile_raw_file(file_path: Path, venue: Literal["binance", "bybit"]) -> FileProfile: ...
  def render_go_nogo_report(profiles: list[FileProfile], out_md: Path) -> Path: ...
  ```

- [x] **Step 1: Khởi tạo Git, `requirements.txt`, `pytest.ini`, `.gitignore` và viết failing test cho `load_config` & `profile_raw_file`**

 Trong `pytest.ini`, cấu hình `pythonpath = .` và `testpaths = "../03. Kiểm thử và Đối soát/03. Pytest suites"` để chạy `pytest` trực tiếp từ `02. Pipeline ETL/`.

```python
# 03. Kiểm thử và Đối soát/03. Pytest suites/test_step1_probe.py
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
```

- [x] **Step 2: Chạy pytest xác nhận test FAIL**

Run (từ `02. Pipeline ETL/`): `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step1_probe.py" -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'src.config'`)

- [x] **Step 3: Cài đặt `pipeline_config.yaml`, `src/config.py`, `conftest.py` và `src/probe.py` (kèm docstring & chú thích tiếng Việt chi tiết)**

Quy tắc nhận diện `detected_ts_unit`: giá trị số `< 1e11` là `"s_float"`, `1e11 <= ts < 1e14` là `"ms"`, `>= 1e14` là `"us"`. Đọc `.zip` qua `zipfile.ZipFile` + CSV stream để không giải nén toàn bộ ra ổ cứng.

- [x] **Step 4: Chạy pytest xác nhận PASS**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step1_probe.py" -v`
Expected: `2 passed`

- [x] **Step 5: Kịch bản kiểm thử hiệu năng & thống kê thực tế (`Perf-T1`)**

Chạy `profile_raw_file` + `render_go_nogo_report` trên dữ liệu thật `BTCUSDT-aggTrades-2025-10-10.zip` (`4.324.091` dòng, `52.271.087` bytes) hoặc tệp nén `>= 1.000.000` dòng, xuất bảng kết quả ra `05. Benchmark và Báo cáo/go_nogo_sample_2025_10_10.md`.
- **Chỉ số bắt buộc báo cáo:** `elapsed_sec`, `throughput (rows/s)`, `RSS delta (MB)`, `row_count`, `min_ts_utc`, `max_ts_utc`, danh sách cột và kết luận `GO/NO-GO`.
- **Ngưỡng đạt (Acceptance Gate):** `throughput >= 300.000 rows/s` và `RSS delta <= 25 MB` (chứng minh đọc stream không nạp toàn bộ CSV vào RAM). *(Kết quả thực tế đã đo: `8,47s`, `510.570 rows/s`, `RSS delta +0,3 MB`, `GO`).*

- [x] **Step 6: Commit**

```powershell
git add "02. Pipeline ETL" "03. Kiểm thử và Đối soát/03. Pytest suites"
git commit -m "feat(step1): project config, synthetic fixtures and GO/NO-GO raw data profiler"
```

---

### Task 2: Bước 2 – Thiết lập Bảng Điều khiển `etl_manifest`, `run_log` & Kiểm tra Độ đầy đủ (`manifest.py`)

**Files:**

- Create: `02. Pipeline ETL/src/perf_gate.py`
- Create: `02. Pipeline ETL/src/manifest.py`
- Test: `03. Kiểm thử và Đối soát/03. Pytest suites/test_step2_manifest.py`

**Interfaces:**

- Consumes: `PipelineConfig` (`Task 1`)
- Produces in `src/perf_gate.py`:
  ```python
  @dataclass(frozen=True)
  class PerfMetrics:
      task_id: str; scenario: str; units_processed: int; unit_name: str
      elapsed_sec: float; throughput_per_sec: float; peak_rss_delta_mb: float
      output_summary: str; passed_gate: bool

  def measure_perf(
      task_id: str, scenario: str, fn: Callable[[], tuple[int, str]],
      *, unit_name: str = "rows", min_throughput: float = 0.0,
      max_elapsed_sec: float | None = None, max_rss_delta_mb: float | None = None,
      log_md: Path | None = None
  ) -> PerfMetrics:
      # Lấy mẫu psutil.Process().memory_info().rss mỗi 25ms trong background thread khi chạy fn(),
      # fn() trả về (units_processed, output_summary); tự động nối 1 dòng kết quả vào bảng Markdown log_md.
  ```
- Produces in `src/manifest.py`:
  ```python
  def compute_sha256(file_path: Path) -> str: ...
  def verify_checksum_file(file_path: Path, checksum_path: Path) -> bool: ...

  @dataclass(frozen=True)
  class CompletenessReport:
      venue: str; symbol: str; year_month: str
      expected_files: int; loaded_files: int; missing_periods: list[str]
      @property
      def ratio(self) -> float: ...
      @property
      def is_complete(self) -> bool: ...

  class ManifestStore:
      def __init__(self, db_path: Path) -> None: ...
      def init_tables(self) -> None: ...
      def should_skip(self, venue: str, symbol: str, period: str, file_hash: str) -> bool: ...
      def record_status(
          self, *, file_name: str, venue: str, symbol: str, period: str, file_hash: str,
          status: Literal["running", "loaded", "failed"], row_count: int = 0,
          quarantine_count: int = 0, source_checksum: str | None = None, error_msg: str | None = None
      ) -> None: ...
      def check_completeness(self, venue: str, symbol: str, year_month: str) -> CompletenessReport: ...
      def log_run(
          self, *, run_id: str, mode: str, from_ym: str, to_ym: str,
          files_seen: int, files_loaded: int, files_skipped: int, files_failed: int,
          rows_loaded: int, status: str, elapsed_sec: float
      ) -> None: ...
  ```
- Bảng `etl_manifest` trong DuckDB có khóa chính `PRIMARY KEY (venue, symbol, period)`. Với Binance theo tháng: `expected_files = 1`, `period = 'YYYY-MM'`. Với Bybit theo ngày: `expected_files = calendar.monthrange(year, month)[1]` (ví dụ `2025-09` là `30`, `2025-10` là `31`, `2025-11` là `30`), `period = 'YYYY-MM-DD'`.

- [x] **Step 1: Viết failing test cho SHA-256, `.CHECKSUM`, `should_skip` và `check_completeness`**

```python
# 03. Kiểm thử và Đối soát/03. Pytest suites/test_step2_manifest.py
from pathlib import Path
from src.manifest import ManifestStore, compute_sha256, verify_checksum_file

def test_checksum_verification(tmp_path: Path, make_binance_zip):
    z = make_binance_zip(tmp_path / "BTCUSDT-aggTrades-2025-09.zip", [(1, 100.0, 1.0, 1, 1, 1756684800000, False)], write_checksum=True)
    chk = tmp_path / "BTCUSDT-aggTrades-2025-09.zip.CHECKSUM"
    assert verify_checksum_file(z, chk) is True
    chk.write_text("0" * 64 + "  BTCUSDT-aggTrades-2025-09.zip\n", encoding="utf-8")
    assert verify_checksum_file(z, chk) is False

def test_manifest_skip_and_retry_rules(tmp_path: Path):
    store = ManifestStore(tmp_path / "meta.duckdb")
    store.init_tables()
    store.record_status(file_name="f.zip", venue="binance", symbol="BTCUSDT", period="2025-09", file_hash="abc", status="loaded", row_count=10)
    assert store.should_skip("binance", "BTCUSDT", "2025-09", "abc") is True
    assert store.should_skip("binance", "BTCUSDT", "2025-09", "xyz") is False
    store.record_status(file_name="f2.gz", venue="bybit", symbol="BTCUSDT", period="2025-10-10", file_hash="def", status="failed", error_msg="corrupt")
    assert store.should_skip("bybit", "BTCUSDT", "2025-10-10", "def") is False

def test_bybit_october_completeness_detects_missing_days(tmp_path: Path):
    store = ManifestStore(tmp_path / "meta.duckdb")
    store.init_tables()
    for d in range(1, 31):  # thiếu ngày 31/10
        store.record_status(file_name=f"BTCUSDT2025-10-{d:02d}.csv.gz", venue="bybit", symbol="BTCUSDT", period=f"2025-10-{d:02d}", file_hash=f"h{d}", status="loaded", row_count=5)
    rep = store.check_completeness("bybit", "BTCUSDT", "2025-10")
    assert rep.expected_files == 31 and rep.loaded_files == 30
    assert rep.missing_periods == ["2025-10-31"] and rep.is_complete is False
```

- [x] **Step 2: Chạy pytest xác nhận FAIL**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step2_manifest.py" -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'src.manifest'`)

- [x] **Step 3: Cài đặt `src/perf_gate.py` và `src/manifest.py` (kèm chú thích tiếng Việt chi tiết)**

Dùng `INSERT OR REPLACE INTO etl_manifest ...` trong DuckDB. Hàm `compute_sha256` đọc theo chunk `1 MB` để không tốn RAM trên tệp `740 MB`.

- [x] **Step 4: Chạy pytest xác nhận PASS**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step2_manifest.py" -v`
Expected: `3 passed`

- [x] **Step 5: Kịch bản kiểm thử hiệu năng & thống kê thực tế (`Perf-T2`)**

Chạy script đo bằng `measure_perf` và ghi vào `05. Benchmark và Báo cáo/per_task_perf_log.md` cho 2 bài kiểm định tải lớn:
1. **Tốc độ băm SHA-256 streaming:** Chạy `compute_sha256` trên tệp nén `>= 50 MB` (`binance_2025-10-10.zip` hoặc tệp nhị phân tạm `64 MB` nếu chạy offline). **Ngưỡng đạt:** tốc độ băm `>= 150 MB/s` và `peak_rss_delta_mb <= 15 MB`.
2. **Độ trễ tra cứu Manifest quy mô nhiều năm:** Nạp `3.650` bản ghi trạng thái (`10` năm tệp ngày) vào `etl_manifest` DuckDB, đo thời gian thực hiện `1.000` lượt `should_skip` liên tiếp và `12` tháng `check_completeness`. **Ngưỡng đạt:** `1.000` lượt `should_skip` hoàn tất `< 1,0s` (`>= 1.000 lookups/s`), `12` tháng `check_completeness` hoàn tất `< 0,5s`, in rõ số tệp `loaded/missing` ra log.

- [x] **Step 6: Commit**

```powershell
git add "02. Pipeline ETL/src/perf_gate.py" "02. Pipeline ETL/src/manifest.py" "03. Kiểm thử và Đối soát/03. Pytest suites/test_step2_manifest.py" "05. Benchmark và Báo cáo/per_task_perf_log.md"
git commit -m "feat(step2): DuckDB manifest store, SHA-256 checksum, completeness checker and perf gate"
```

---

### Task 3: Bước 3 – Module Tải dữ liệu, Kiểm tra chất lượng (Validate), Cách ly lỗi (Quarantine) & Chuẩn hóa nguyên tử (`downloader.py`, `ingest.py`)

**Files:**

- Create: `02. Pipeline ETL/src/downloader.py`
- Create: `02. Pipeline ETL/src/ingest.py`
- Test: `03. Kiểm thử và Đối soát/03. Pytest suites/test_step3_ingest_validate.py`

**Interfaces:**

- Consumes: `PipelineConfig` (`Task 1`), `ManifestStore`, `compute_sha256`, `verify_checksum_file` (`Task 2`)
- Produces in `src/downloader.py`:
  ```python
  def build_download_plan(cfg: PipelineConfig, symbols: Sequence[str], year_months: Sequence[str]) -> list[dict]:
      # Trả về list[{"venue", "symbol", "period", "year_month", "url", "checksum_url", "dest_path"}]
  def download_file(url: str, dest_path: Path, timeout: int = 60) -> Path: ...
  ```
- Produces in `src/ingest.py`:
  ```python
  class SchemaValidationError(ValueError): ...
  class CorruptedArchiveError(ValueError): ...

  @dataclass(frozen=True)
  class IngestOutcome:
      file_path: Path; venue: str; symbol: str; period: str; year_month: str
      action: Literal["loaded", "skipped", "failed"]
      valid_rows: int; quarantine_rows: int; batch_id: str; error: str | None = None

  def parse_file_metadata(file_path: Path) -> tuple[str, str, str, str]:
      # Trả về (venue, symbol, period, year_month) từ tên tệp chuẩn của Binance/Bybit
  def ingest_single_file(
      cfg: PipelineConfig, store: ManifestStore, file_path: Path,
      *, force: bool = False, fail_before_commit: bool = False
  ) -> IngestOutcome: ...
  ```
- Quy tắc Validate & Quarantine trong `ingest_single_file`:
  1. Kiểm tra tính nguyên vẹn `.zip` / `.gz` (hỏng → ném/bắt `CorruptedArchiveError`, ghi `status='failed'`).
  2. Kiểm tra tập cột bắt buộc:
     - Binance: `{"agg_trade_id", "price", "quantity", "transact_time", "is_buyer_maker"}` (nếu dòng đầu là toàn chữ số 7 cột thì tự gán tên cột chuẩn Binance — **Review Focus 2**).
     - Bybit: `{"timestamp", "symbol", "side", "size", "price", "trdMatchID"}` (bỏ qua cột thừa như `RPI` — **Review Focus 2**). Thiếu cột bắt buộc → `SchemaValidationError`, ghi `status='failed'`.
  3. Phân loại từng dòng trong DuckDB:
     - `NULL_REQUIRED`: trường khóa hoặc giá/khối lượng/thời gian bị NULL.
     - `INVALID_PRICE_QTY`: `price <= 0 OR quantity <= 0`.
     - `TIMESTAMP_UNIT_ERROR`: Binance `transact_time < 100000000000` hoặc `>= 100000000000000` (bắt lỗi micro giây `µs` `ETL-05`); Bybit `timestamp < 100000000` hoặc `>= 100000000000`.
     - `OUT_OF_PERIOD`: ngày UTC của `trade_ts_utc` không thuộc `year_month` mục tiêu.
     - `DUPLICATE_TRADE_ID`: giữ dòng đầu tiên theo thứ tự xuất hiện (`ROW_NUMBER() OVER (PARTITION BY trade_id) > 1` đẩy sang quarantine).
  4. Chuẩn hóa đúng 11 cột `Canonical_Data_Dictionary.md` (`venue, market_type, symbol, trade_id, trade_ts_utc, trade_date, price, quantity, quote_volume, taker_side, ingest_batch_id`), trong đó Bybit tính mili giây bằng `ROUND(timestamp * 1000)::BIGINT` (**Review Focus 1**), Binance `is_buyer_maker=True -> 'SELL'`, `False -> 'BUY'`.
  5. Ghi nguyên tử: xuất ra tệp tạm `.tmp_{batch_id}.parquet` (nén `ZSTD`), nếu `fail_before_commit=True` (dùng cho test `ETL-06`) thì xóa tệp tạm và ném `RuntimeError`; ngược lại dùng `os.replace` đổi tên thành `staging/venue={venue}/symbol={symbol}/year_month={year_month}/part_{period}.parquet`. Dòng lỗi (nếu `> 0`) ghi vào `quarantine/venue={venue}/symbol={symbol}/part_{period}_{batch_id}.parquet` kèm cột `quarantine_reason`.

- [ ] **Step 1: Viết failing test kiểm chứng chuẩn hóa 11 cột, độ chính xác mili giây Bybit, cột thừa `RPI`, file Binance không tiêu đề và 5 lý do Quarantine**

```python
# 03. Kiểm thử và Đối soát/03. Pytest suites/test_step3_ingest_validate.py
import duckdb
from pathlib import Path
from src.manifest import ManifestStore
from src.ingest import ingest_single_file

def test_bybit_rounding_ms_and_extra_rpi_column(sample_config, make_bybit_gz, tmp_path: Path):
    # 1760054400.055 * 1000 trong float IEEE-754 dễ thành .0549999 -> phải ra đúng .055
    f = make_bybit_gz(
        tmp_path / "BTCUSDT2025-10-10.csv.gz",
        [(1760054400.055, "BTCUSDT", "Buy", 0.5, 120000.0, "PlusTick", "id-1", 1.0, 0.5, 60000.0, 0),
         (1760054401.000, "BTCUSDT", "Sell", -1.0, 120000.0, "MinusTick", "id-bad-qty", 1.0, -1.0, -120000.0, 0),
         (1760054400.055, "BTCUSDT", "Buy", 0.5, 120000.0, "PlusTick", "id-1", 1.0, 0.5, 60000.0, 0)],  # trùng trade_id
        extra_rpi_col=True,
    )
    store = ManifestStore(sample_config.db_path); store.init_tables()
    out = ingest_single_file(sample_config, store, f)
    assert out.action == "loaded" and out.valid_rows == 1 and out.quarantine_rows == 2

    pq = sample_config.staging_dir / "venue=bybit/symbol=BTCUSDT/year_month=2025-10/part_2025-10-10.parquet"
    row = duckdb.sql(f"SELECT epoch_ms(trade_ts_utc), taker_side, quote_volume FROM read_parquet('{pq.as_posix()}')").fetchone()
    assert row == (1760054400055, "BUY", 60000.0)

def test_binance_headerless_and_buyer_maker_mapping(sample_config, make_binance_zip, tmp_path: Path):
    f = make_binance_zip(
        tmp_path / "SOLUSDT-aggTrades-2025-09.zip",
        [(9001, 200.0, 10.0, 1, 1, 1756684800100, True),     # True -> SELL
         (9002, 200.0, 5.0, 2, 2, 1759276800000, False)],    # 2025-10-01 -> OUT_OF_PERIOD cho 2025-09
        include_header=False,
    )
    store = ManifestStore(sample_config.db_path); store.init_tables()
    out = ingest_single_file(sample_config, store, f)
    assert out.valid_rows == 1 and out.quarantine_rows == 1
    pq = sample_config.staging_dir / "venue=binance/symbol=SOLUSDT/year_month=2025-09/part_2025-09.parquet"
    side, qv = duckdb.sql(f"SELECT taker_side, quote_volume FROM read_parquet('{pq.as_posix()}')").fetchone()
    assert side == "SELL" and qv == 2000.0
```

- [ ] **Step 2: Chạy pytest xác nhận FAIL**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step3_ingest_validate.py" -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'src.ingest'`)

- [ ] **Step 3: Cài đặt `src/downloader.py` và `src/ingest.py`**

Với tệp `.zip` của Binance, mở luồng tệp CSV bên trong bằng `zipfile.ZipFile` sang một tệp tạm stream hoặc đọc trực tiếp vào bảng tạm DuckDB in-memory rồi chạy SQL phân tách valid/quarantine và `COPY ... TO ... (FORMAT PARQUET, COMPRESSION ZSTD)`. Với `.csv.gz` của Bybit, DuckDB `read_csv(..., auto_detect=false, all_varchar=true)` đọc trực tiếp nén gzip không cần giải nén trung gian.

- [ ] **Step 4: Chạy pytest xác nhận PASS**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step3_ingest_validate.py" -v`
Expected: `2 passed`

- [ ] **Step 5: Kịch bản kiểm thử hiệu năng & thống kê chất lượng dữ liệu thực tế (`Perf-T3`)**

Dùng `measure_perf` chạy `ingest_single_file` trong thư mục tạm trên tệp thật `BTCUSDT-aggTrades-2025-10-10.zip` (`4.324.091` dòng; hoặc tệp nén sinh `1.000.000` dòng có trộn `1.000` dòng vi phạm đủ 5 rule DQ nếu không có sẵn file thật), ghi kết quả vào `05. Benchmark và Báo cáo/per_task_perf_log.md`:
- **Thống kê đầu ra bắt buộc in rõ:** `valid_rows`, `quarantine_rows` (chi tiết số dòng theo từng `quarantine_reason`), dung lượng file nén đầu vào so với `part_*.parquet` (ZSTD), tỷ lệ nén so với CSV giải nén, và tổng `SUM(quote_volume)` (USDT).
- **Ngưỡng đạt (Acceptance Gate):** `throughput >= 800.000 rows/s` (4,32M dòng hoàn tất `< 5,5s`), `peak_rss_delta_mb <= 350 MB`, tỷ lệ nén `Parquet ZSTD <= 25 MB` cho 4,32M dòng (nén `>= 10×` so với CSV giải nén `278 MB`), và `valid_rows + quarantine_rows == tổng dòng gốc`.

- [ ] **Step 6: Commit**

```powershell
git add "02. Pipeline ETL/src/downloader.py" "02. Pipeline ETL/src/ingest.py" "03. Kiểm thử và Đối soát/03. Pytest suites/test_step3_ingest_validate.py" "05. Benchmark và Báo cáo/per_task_perf_log.md"
git commit -m "feat(step3): streaming ingest, 5-rule DQ quarantine and atomic Parquet partition writer"
```

---

### Task 4: Bước 4 – Xây dựng 3 bảng Data Mart phục vụ Phân tích & Power BI (`mart/builder.py`)

**Files:**

- Create: `02. Pipeline ETL/src/mart/__init__.py`
- Create: `02. Pipeline ETL/src/mart/builder.py`
- Test: `03. Kiểm thử và Đối soát/03. Pytest suites/test_step4_mart.py`

**Interfaces:**

- Consumes: các phân vùng Parquet trong `cfg.staging_dir` (`Task 3`), `PipelineConfig` (`Task 1`)
- Produces in `src/mart/builder.py`:
  ```python
  def build_all_marts(cfg: PipelineConfig) -> dict[str, int]:
      # Ghi nguyên tử 3 file:
      #   cfg.mart_dir / "mart_market_1m.parquet"
      #   cfg.mart_dir / "mart_cross_venue_1m.parquet"
      #   cfg.mart_dir / "mart_session_1h.parquet"
      # Trả về số dòng của từng bảng: {"mart_market_1m": n1, "mart_cross_venue_1m": n2, "mart_session_1h": n3}
  ```
- Công thức SQL cố định theo `Canonical_Data_Dictionary.md`:
  - `mart_market_1m`: nhóm theo `(time_bucket(INTERVAL '1 minute', trade_ts_utc) AS bucket_1m, venue, symbol)`. Dùng `arg_min(price, trade_ts_utc)` cho `open_price`, `arg_max(price, trade_ts_utc)` cho `close_price`, `vwap = SUM(quote_volume) / SUM(quantity)`, `net_volume_delta = buy_quote_vol - sell_quote_vol`, `cvd_day = SUM(net_volume_delta) OVER (PARTITION BY venue, symbol, CAST(bucket_1m AS DATE) ORDER BY bucket_1m)`, `tfi_1m = COALESCE((buy_quote_vol - sell_quote_vol) / NULLIF(buy_quote_vol + sell_quote_vol, 0), 0.0)`, kèm `event_window`.
  - `mart_cross_venue_1m`: `INNER JOIN` `mart_market_1m` của `binance` và `bybit` theo `(bucket_1m, symbol)` (**Review Focus 5**). Tính `mid_price = (vwap_binance + vwap_bybit) / 2.0`, `spread_bps = (vwap_bybit - vwap_binance) / mid_price * 10000.0`, `is_arbitrage_opportunity = ABS(spread_bps) > cfg.taker_fee_bps`, `is_dislocation_regime = ABS(spread_bps) > cfg.dislocation_bps`, `phase`, `event_window`, `session`.
  - `mart_session_1h`: từ giá đóng cửa (hoặc VWAP) mỗi **5 phút**, tính $r_{5m} = \ln(P_t / P_{t-1})$ trong cùng `(venue, symbol)`, lấy trung bình hoặc tổng hợp theo cặp ở khung 1 giờ: `realized_volatility = COALESCE(SQRT(SUM(r_5m * r_5m)), 0.0)` (dùng VWAP gộp 2 sàn theo khung 5 phút cho mỗi `symbol` để có 1 chuỗi giá đại diện mỗi cặp), `binance_vol_share = vol_binance / NULLIF(vol_binance + vol_bybit, 0)`, `bybit_vol_share = 1.0 - binance_vol_share`, `avg_spread_bps`, `max_spread_bps = MAX(ABS(spread_bps))`, `phase`, `session`.

- [ ] **Step 1: Viết failing test kiểm chứng tính toán VWAP, TFI, CVD, Spread bps, nhãn `event_window`/`phase`/`session`, đường dẫn tiếng Việt và phút chỉ có 1 sàn**

```python
# 03. Kiểm thử và Đối soát/03. Pytest suites/test_step4_mart.py
import dataclasses, duckdb, pytest
from pathlib import Path
from src.manifest import ManifestStore
from src.ingest import ingest_single_file
from src.mart.builder import build_all_marts

def test_marts_compute_exact_spread_cvd_and_windows_on_vietnamese_path(
    sample_config, make_binance_zip, make_bybit_gz, tmp_path: Path
):
    vn_root = tmp_path / "Thư mục Tiếng Việt Có Dấu"
    cfg = dataclasses.replace(
        sample_config,
        staging_dir=vn_root / "staging", mart_dir=vn_root / "mart",
        quarantine_dir=vn_root / "quarantine", db_path=vn_root / "meta.duckdb",
    )
    store = ManifestStore(cfg.db_path); store.init_tables()

    # Phút 1 (2025-10-10 21:15:00 UTC -> 1760130900000 ms): cả 2 sàn có giao dịch
    # Binance VWAP = 100000, Bybit VWAP = 100200 -> mid = 100100, spread_bps = 200/100100*1e4 = 19.98002 bps (> 10.5)
    # Phút 2 (21:16:00 UTC -> 1760130960000 ms): chỉ có Binance -> KHÔNG được lọt vào mart_cross_venue_1m
    bz = make_binance_zip(tmp_path / "BTCUSDT-aggTrades-2025-10-10.zip", [
        (1, 100000.0, 1.0, 1, 1, 1760130900100, True),   # SELL 100,000
        (2, 100000.0, 3.0, 2, 2, 1760130910000, False),  # BUY  300,000 -> TFI = +0.5, net_delta = +200,000
        (3, 99500.0,  1.0, 3, 3, 1760130960100, True),   # Phút 21:16 chỉ có Binance
    ])
    by = make_bybit_gz(tmp_path / "BTCUSDT2025-10-10.csv.gz", [
        (1760130905.000, "BTCUSDT", "Sell", 2.0, 100200.0, "MinusTick", "u-1", 1.0, 2.0, 200400.0, 0),
    ])
    ingest_single_file(cfg, store, bz)
    ingest_single_file(cfg, store, by)

    counts = build_all_marts(cfg)
    assert counts == {"mart_market_1m": 3, "mart_cross_venue_1m": 1, "mart_session_1h": 1}

    cv = duckdb.sql(f"SELECT spread_bps, is_arbitrage_opportunity, is_dislocation_regime, phase, event_window, session FROM read_parquet('{(cfg.mart_dir / 'mart_cross_venue_1m.parquet').as_posix()}')").fetchone()
    assert cv[0] == pytest.approx(200.0 / 100100.0 * 10000.0, rel=1e-5)
    assert cv[1] is True and cv[2] is False
    assert cv[3] == "2_shock" and cv[4] == "40m_cascade_2050_2130" and cv[5] == "Late"
```

- [ ] **Step 2: Chạy pytest xác nhận FAIL**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step4_mart.py" -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'src.mart.builder'`)

- [ ] **Step 3: Cài đặt `src/mart/builder.py`**

Đọc staging bằng `read_parquet(f"{cfg.staging_dir.as_posix()}/venue=*/symbol=*/year_month=*/*.parquet", hive_partitioning=false)`. Ghi cả 3 bảng Mart qua tệp tạm `.tmp` rồi `os.replace` để Power BI đang mở file không đọc phải file ghi dở.

- [ ] **Step 4: Chạy pytest xác nhận PASS**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step4_mart.py" -v`
Expected: `1 passed`

- [ ] **Step 5: Kịch bản kiểm thử hiệu năng tổng hợp Mart & thống kê vi cấu trúc (`Perf-T4`)**

Dùng `measure_perf` chạy `build_all_marts` trên dữ liệu Staging quy mô lớn (`>= 2.000.000` dòng phủ đủ `1.440` phút của cả 2 sàn `binance` và `bybit` trong ngày cú sốc `2025-10-10` — dùng dữ liệu thật đã nạp hoặc sinh phân phối sát thật), ghi kết quả vào `05. Benchmark và Báo cáo/per_task_perf_log.md`:
- **Thống kê đầu ra bắt buộc in rõ:** số dòng và dung lượng (KB) của từng file `mart_market_1m.parquet`, `mart_cross_venue_1m.parquet`, `mart_session_1h.parquet`; giá trị `min / median / P95 / max` của `spread_bps`; tỷ lệ phút `is_arbitrage_opportunity = True`; `min / max` của `tfi_1m` và `cvd_day`; `realized_volatility` cao nhất theo giờ.
- **Ngưỡng đạt (Acceptance Gate):** Tổng thời gian dựng cả 3 bảng Mart `< 2,0s` (`throughput >= 1.500.000 staging_rows/s`), `peak_rss_delta_mb <= 300 MB`, và tổng dung lượng 3 file Parquet Mart cho 1 ngày `< 1,0 MB` (đảm bảo 3 tháng `< 30 MB` để Power BI Desktop nạp tức thì).

- [ ] **Step 6: Commit**

```powershell
git add "02. Pipeline ETL/src/mart" "03. Kiểm thử và Đối soát/03. Pytest suites/test_step4_mart.py" "05. Benchmark và Báo cáo/per_task_perf_log.md"
git commit -m "feat(step4): build 1m market, 1m cross-venue spread and 1h session Parquet marts"
```

---

### Task 5: Bước 5 – Điều phối Nạp tăng dần, Lũy đẳng, Đối soát tự động & CLI một lệnh (`reconcile.py`, `pipeline.py`, `main.py`)

**Files:**

- Create: `02. Pipeline ETL/src/reconcile.py`
- Create: `02. Pipeline ETL/src/pipeline.py`
- Create: `02. Pipeline ETL/main.py`
- Test: `03. Kiểm thử và Đối soát/03. Pytest suites/test_step5_incremental_reconcile.py`

**Interfaces:**

- Consumes: `PipelineConfig`, `ManifestStore`, `CompletenessReport`, `ingest_single_file`, `build_all_marts` (`Task 1–4`)
- Produces in `src/reconcile.py`:
  ```python
  @dataclass(frozen=True)
  class CheckResult:
      check_id: str; passed: bool; violations: int; detail: str

  def run_reconciliation(cfg: PipelineConfig, store: ManifestStore) -> list[CheckResult]:
      # Kiểm tra đủ 5 quy tắc đối soát:
      # TC-SIT-002: COUNT(*) == COUNT(DISTINCT venue, symbol, trade_id) trên staging
      # TC-REC-001: SUM(row_count) trong etl_manifest (status='loaded') == COUNT(*) trên staging
      # TC-REC-002: |SUM(quote_volume)_staging - SUM(total_quote_vol)_mart_1m| <= 1e-2 cho từng (venue, symbol)
      # TC-REC-003: low_price <= vwap <= high_price trên 100% dòng mart_market_1m
      # TC-REC-004: -1.000001 <= tfi_1m <= 1.000001 trên 100% dòng mart_market_1m
  ```
- Produces in `src/pipeline.py`:
  ```python
  @dataclass(frozen=True)
  class PipelineRunSummary:
      run_id: str; mode: Literal["incremental", "full"]
      outcomes: list[IngestOutcome]; completeness: list[CompletenessReport]
      mart_counts: dict[str, int]; reconciliations: list[CheckResult]; elapsed_sec: float
      @property
      def ok(self) -> bool: ...  # không có outcome 'failed' và mọi CheckResult đều passed

  def run_pipeline(
      cfg: PipelineConfig, *, from_ym: str, to_ym: str,
      mode: Literal["incremental", "full"] = "incremental",
      symbols: Sequence[str] | None = None, skip_mart: bool = False
  ) -> PipelineRunSummary: ...
  ```

  - Chế độ `full`: xóa sạch các phân vùng staging thuộc `[from_ym, to_ym]` của `symbols` được chọn, truyền `force=True` cho mọi tệp khớp kỳ trong `cfg.raw_dir`.
  - Chế độ `incremental`: truyền `force=False`; tệp không đổi bỏ qua ngay nhờ `should_skip`; tệp ngày Bybit mới hoặc được cập nhật ghi đè đúng `part_{period}.parquet` của ngày đó (**Review Focus 4**).
- Produces in `main.py`: CLI `argparse` với các lệnh con:
  - `python main.py probe --dir <raw_dir> --out <md_path>`
  - `python main.py download --from 2025-09 --to 2025-11 [--symbols BTCUSDT SOLUSDT]`
  - `python main.py run --from 2025-09 --to 2025-11 [--mode incremental|full]` (trả exit code `0` nếu `summary.ok`, `1` nếu lỗi)
  - `python main.py reconcile`

- [ ] **Step 1: Viết failing test cho nạp tăng dần 09→10→11, chạy lại bỏ qua 100%, cập nhật 1 ngày Bybit không mất ngày khác và đối soát `TC-REC`**

```python
# 03. Kiểm thử và Đối soát/03. Pytest suites/test_step5_incremental_reconcile.py
import duckdb
from pathlib import Path
from src.pipeline import run_pipeline

def test_incremental_progression_rerun_and_single_day_overwrite(sample_config, make_binance_zip, make_bybit_gz):
    raw_bz = sample_config.raw_dir / "binance"; raw_by = sample_config.raw_dir / "bybit"
    raw_bz.mkdir(parents=True, exist_ok=True); raw_by.mkdir(parents=True, exist_ok=True)

    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-09.zip", [(1, 110000.0, 1.0, 1, 1, 1756684800100, False)])
    make_bybit_gz(raw_by / "BTCUSDT2025-09-01.csv.gz", [(1756684801.0, "BTCUSDT", "Buy", 1.0, 110010.0, "PlusTick", "b9-1", 1.0, 1.0, 110010.0, 0)])
    make_bybit_gz(raw_by / "BTCUSDT2025-09-02.csv.gz", [(1756771201.0, "BTCUSDT", "Sell", 2.0, 110020.0, "MinusTick", "b9-2", 1.0, 2.0, 220040.0, 0)])

    # Lần 1: nạp tháng 09
    s1 = run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-09", symbols=("BTCUSDT",))
    assert s1.ok and sum(o.action == "loaded" for o in s1.outcomes) == 3

    # Lần 2: chạy lại không đổi -> bỏ qua 100%
    s2 = run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-09", symbols=("BTCUSDT",))
    assert s2.ok and all(o.action == "skipped" for o in s2.outcomes)

    # Lần 3 (Review Focus 4): cập nhật riêng ngày 2025-09-02 của Bybit -> ngày 2025-09-01 phải còn nguyên!
    make_bybit_gz(raw_by / "BTCUSDT2025-09-02.csv.gz", [(1756771201.0, "BTCUSDT", "Sell", 5.0, 110020.0, "MinusTick", "b9-2-new", 1.0, 5.0, 550100.0, 0)])
    s3 = run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-09", symbols=("BTCUSDT",))
    assert s3.ok
    assert [o.action for o in s3.outcomes].count("loaded") == 1
    total_bybit_rows = duckdb.sql(f"SELECT COUNT(*) FROM read_parquet('{(sample_config.staging_dir / 'venue=bybit/symbol=BTCUSDT/year_month=2025-09/*.parquet').as_posix()}')").fetchone()[0]
    assert total_bybit_rows == 2
    assert all(c.passed for c in s3.reconciliations)
```

- [ ] **Step 2: Chạy pytest xác nhận FAIL**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step5_incremental_reconcile.py" -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'src.pipeline'`)

- [ ] **Step 3: Cài đặt `src/reconcile.py`, `src/pipeline.py` và `main.py`**
- [ ] **Step 4: Chạy toàn bộ pytest từ Task 1–5 xác nhận PASS**

Run: `pytest -v`
Expected: tất cả test đều PASS

- [ ] **Step 5: Kịch bản kiểm thử hiệu năng Nạp tăng dần vs. Chạy lại vs. Cập nhật 1 ngày (`Perf-T5`)**

Trên tập dữ liệu nhiều tệp (`1` tệp tháng Binance + `15` tệp ngày Bybit, tổng `>= 1.500.000` dòng), dùng `measure_perf` đo và đối chiếu 3 lượt gọi `run_pipeline` liên tiếp, ghi vào `05. Benchmark và Báo cáo/per_task_perf_log.md`:
1. **Lượt 1 (Cold Load 16 tệp + Mart + 5 rule Đối soát):** Ghi nhận `T_cold`, số dòng nạp, và sai số đối soát `|Σ staging - Σ mart_1m|`.
2. **Lượt 2 (Idempotent Rerun – không đổi tệp, `skip_mart=True` khi `loaded==0` hoặc kiểm tra manifest):** Ghi nhận `T_rerun` (`0` tệp nạp lại).
3. **Lượt 3 (Delta Update – chỉ sửa 1 tệp ngày Bybit):** Ghi nhận `T_delta` (`1` tệp nạp lại + dựng lại Mart + đối soát).
- **Ngưỡng đạt (Acceptance Gate):** `T_rerun <= T_cold / 10` (chạy lại nhanh hơn nạp mới ít nhất **`10×`**); `T_delta <= T_cold / 3` (cập nhật 1 ngày nhanh hơn nạp lại toàn bộ ít nhất **`3×`**); thời gian chạy bộ 5 quy tắc `run_reconciliation` `< 1,0s` với `0` vi phạm.

- [ ] **Step 6: Commit**

```powershell
git add "02. Pipeline ETL/src/reconcile.py" "02. Pipeline ETL/src/pipeline.py" "02. Pipeline ETL/main.py" "03. Kiểm thử và Đối soát/03. Pytest suites/test_step5_incremental_reconcile.py" "05. Benchmark và Báo cáo/per_task_perf_log.md"
git commit -m "feat(step5): incremental orchestrator, automated reconciliation and unified CLI"
```

---

### Task 6: Bước 6 – Kiểm thử 6 Kịch bản lỗi có kiểm soát (`ETL-01`..`ETL-06`) & Xuất Báo cáo Kiểm thử

**Files:**

- Create: `03. Kiểm thử và Đối soát/03. Pytest suites/test_step6_fault_injection.py`
- Create: `scripts/generate_test_report.py`

**Interfaces:**

- Consumes: `run_pipeline`, `ingest_single_file`, `ManifestStore` (`Task 2, 3, 5`)
- Produces:
  - 6 hàm kiểm thử mang đúng mã định danh trong Bảng 7.2 của Đề cương:
    1. `test_ETL01_idempotent_rerun_zero_duplicates`
    2. `test_ETL02_missing_bybit_daily_file_warns_completeness`
    3. `test_ETL03_schema_drift_renamed_column_preserves_existing_partition`
    4. `test_ETL04_corrupted_archive_isolated_from_healthy_files`
    5. `test_ETL05_microsecond_timestamp_quarantined_by_dq_rule`
    6. `test_ETL06_mid_write_failure_leaves_no_partial_partition`
  - `scripts/generate_test_report.py`: chạy `pytest --junitxml="05. Benchmark và Báo cáo/pytest_report.xml"` rồi chuyển thành bảng Markdown `05. Benchmark và Báo cáo/test_report.md` (cột: `Test Suite | Test Name | Status | Time (s)`).

- [ ] **Step 1: Viết đầy đủ 6 hàm kiểm thử lỗi `ETL-01`..`ETL-06`**

```python
# 03. Kiểm thử và Đối soát/03. Pytest suites/test_step6_fault_injection.py
import duckdb, pytest
from pathlib import Path
from src.manifest import ManifestStore
from src.ingest import ingest_single_file
from src.pipeline import run_pipeline

def test_ETL01_idempotent_rerun_zero_duplicates(sample_config, make_binance_zip):
    raw_bz = sample_config.raw_dir / "binance"; raw_bz.mkdir(parents=True, exist_ok=True)
    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-10.zip", [(1, 120000.0, 1.0, 1, 1, 1760054400100, False)])
    run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    s2 = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    assert sum(o.action == "loaded" for o in s2.outcomes) == 0 and s2.ok

def test_ETL02_missing_bybit_daily_file_warns_completeness(sample_config, make_bybit_gz):
    raw_by = sample_config.raw_dir / "bybit"; raw_by.mkdir(parents=True, exist_ok=True)
    make_bybit_gz(raw_by / "BTCUSDT2025-10-10.csv.gz", [(1760054400.5, "BTCUSDT", "Buy", 1.0, 120000.0, "PlusTick", "u1", 1.0, 1.0, 120000.0, 0)])
    s = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    bybit_comp = [c for c in s.completeness if c.venue == "bybit"][0]
    assert not bybit_comp.is_complete and bybit_comp.loaded_files == 1 and "2025-10-11" in bybit_comp.missing_periods

def test_ETL03_schema_drift_renamed_column_preserves_existing_partition(sample_config, make_bybit_gz):
    raw_by = sample_config.raw_dir / "bybit"; raw_by.mkdir(parents=True, exist_ok=True)
    target = raw_by / "BTCUSDT2025-10-10.csv.gz"
    make_bybit_gz(target, [(1760054400.5, "BTCUSDT", "Buy", 1.5, 120000.0, "PlusTick", "u-good", 1.0, 1.5, 180000.0, 0)])
    run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))

    # Đổi tên cột 'size' -> 'qty' giả lập schema drift
    make_bybit_gz(target, [(1760054400.5, "BTCUSDT", "Buy", 9.0, 120000.0, "PlusTick", "u-bad", 1.0, 9.0, 1080000.0, 0)], rename_col={"size": "qty"})
    s2 = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    assert not s2.ok and s2.outcomes[0].action == "failed"
    pq = sample_config.staging_dir / "venue=bybit/symbol=BTCUSDT/year_month=2025-10/part_2025-10-10.parquet"
    assert duckdb.sql(f"SELECT trade_id FROM read_parquet('{pq.as_posix()}')").fetchone()[0] == "u-good"

def test_ETL04_corrupted_archive_isolated_from_healthy_files(sample_config, make_binance_zip, make_bybit_gz):
    raw_bz = sample_config.raw_dir / "binance"; raw_by = sample_config.raw_dir / "bybit"
    raw_bz.mkdir(parents=True, exist_ok=True); raw_by.mkdir(parents=True, exist_ok=True)
    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-10.zip", [(1, 120000.0, 1.0, 1, 1, 1760054400100, False)])
    bad_gz = make_bybit_gz(raw_by / "BTCUSDT2025-10-10.csv.gz", [(1760054400.5, "BTCUSDT", "Buy", 1.0, 120000.0, "PlusTick", "u1", 1.0, 1.0, 120000.0, 0)])
    bad_gz.write_bytes(bad_gz.read_bytes()[:12])  # cắt hỏng file gzip

    s = run_pipeline(sample_config, from_ym="2025-10", to_ym="2025-10", symbols=("BTCUSDT",))
    actions = {o.venue: o.action for o in s.outcomes}
    assert actions == {"binance": "loaded", "bybit": "failed"}

def test_ETL05_microsecond_timestamp_quarantined_by_dq_rule(sample_config, make_binance_zip):
    raw_bz = sample_config.raw_dir / "binance"; raw_bz.mkdir(parents=True, exist_ok=True)
    f = make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-10.zip", [
        (1, 120000.0, 1.0, 1, 1, 1760054400100, False),       # ms hợp lệ
        (2, 120000.0, 1.0, 2, 2, 1760054400100000, False),    # µs sai đơn vị (16 chữ số)
    ])
    store = ManifestStore(sample_config.db_path); store.init_tables()
    out = ingest_single_file(sample_config, store, f)
    assert out.valid_rows == 1 and out.quarantine_rows == 1
    q_pq = next((sample_config.quarantine_dir / "venue=binance/symbol=BTCUSDT").glob("*.parquet"))
    reason = duckdb.sql(f"SELECT quarantine_reason FROM read_parquet('{q_pq.as_posix()}')").fetchone()[0]
    assert reason == "TIMESTAMP_UNIT_ERROR"

def test_ETL06_mid_write_failure_leaves_no_partial_partition(sample_config, make_binance_zip):
    raw_bz = sample_config.raw_dir / "binance"; raw_bz.mkdir(parents=True, exist_ok=True)
    f = make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-10.zip", [(1, 120000.0, 1.0, 1, 1, 1760054400100, False)])
    store = ManifestStore(sample_config.db_path); store.init_tables()
    ingest_single_file(sample_config, store, f)  # nạp bản sạch trước

    f2 = make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-10.zip", [(99, 99999.0, 9.0, 9, 9, 1760054400900, True)])
    with pytest.raises(RuntimeError):
        ingest_single_file(sample_config, store, f2, force=True, fail_before_commit=True)

    part_dir = sample_config.staging_dir / "venue=binance/symbol=BTCUSDT/year_month=2025-10"
    assert list(part_dir.glob(".tmp*")) == []
    assert duckdb.sql(f"SELECT trade_id FROM read_parquet('{(part_dir / 'part_2025-10.parquet').as_posix()}')").fetchone()[0] == "1"
```

- [ ] **Step 2: Chạy pytest cho `test_step6_fault_injection.py`, sửa bất kỳ lỗ hổng nào phát hiện ở `ingest.py` / `pipeline.py`**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step6_fault_injection.py" -v`
Expected: `6 passed`

- [ ] **Step 3: Viết `scripts/generate_test_report.py` và sinh báo cáo kiểm thử**

Run (từ `PROJECT_ROOT`): `python scripts/generate_test_report.py`
Expected: Tạo ra `05. Benchmark và Báo cáo/pytest_report.xml` và `05. Benchmark và Báo cáo/test_report.md` với `0 failed`.

- [ ] **Step 4: Kịch bản kiểm thử thời gian phát hiện lỗi & khôi phục phân vùng lớn (`Perf-T6`)**

Dùng `measure_perf` kiểm định tốc độ dừng an toàn (fail-fast) và bảo toàn dữ liệu trên một phân vùng Staging lớn đã có sẵn (`>= 1.000.000` dòng), ghi vào `05. Benchmark và Báo cáo/per_task_perf_log.md`:
- Thử ghi đè bằng tệp sai cột (`ETL-03`), tệp nén hỏng (`ETL-04`) và lỗi giữa chừng trước lúc commit (`ETL-06`).
- **Ngưỡng đạt (Acceptance Gate):** Thời gian phát hiện lỗi `ETL-03` và `ETL-04` `< 0,5s` (bắt lỗi ngay ở bước đọc header/archive, không tốn công quét dữ liệu); sau `ETL-06`, phân vùng cũ `1.000.000` dòng đọc lại khớp `100%` tổng `quote_volume` trong `< 0,2s` và `0` tệp `.tmp*` tồn đọng.

- [ ] **Step 5: Commit**

```powershell
git add "03. Kiểm thử và Đối soát/03. Pytest suites/test_step6_fault_injection.py" scripts/generate_test_report.py "05. Benchmark và Báo cáo/test_report.md" "05. Benchmark và Báo cáo/per_task_perf_log.md"
git commit -m "test(step6): ETL-01..06 controlled fault injection suite and automated test report"
```

---

### Task 7: Bước 7 – Benchmark đối chứng `S1`–`S4`: Đề xuất (`DuckDB + Parquet + Incremental`) vs. Cơ sở (`Pandas + CSV + Full Reload`)

**Files:**

- Create: `02. Pipeline ETL/src/bench/__init__.py`
- Create: `02. Pipeline ETL/src/bench/baseline_pandas.py`
- Create: `02. Pipeline ETL/src/bench/runner.py`
- Modify: `02. Pipeline ETL/main.py` (nối subcommand `bench`)
- Test: `03. Kiểm thử và Đối soát/03. Pytest suites/test_step7_benchmark.py`

**Interfaces:**

- Consumes: `run_pipeline` (`Task 5`), `PipelineConfig` (`Task 1`)
- Produces in `src/bench/baseline_pandas.py`:
  ```python
  def run_pandas_full_baseline(cfg: PipelineConfig, *, from_ym: str, to_ym: str, symbols: Sequence[str]) -> dict[str, int | float]:
      # Giải nén & đọc toàn bộ mọi file khớp [from_ym, to_ym] bằng pandas.read_csv,
      # chuẩn hóa Canonical Schema ra CSV trong staging_csv/, tính lại 3 bảng Mart ra CSV.
      # Trả về {"files_loaded": n, "rows_loaded": r, "storage_bytes": b}
  ```
- Produces in `src/bench/runner.py`:
  ```python
  def run_benchmark_suite(
      cfg: PipelineConfig, *, repeats: int = 3, symbols: Sequence[str] = ("BTCUSDT",),
      out_csv: Path, out_chart: Path, compression_csv: Path | None = None
  ) -> pd.DataFrame:
      # Chạy 4 kịch bản S1 (nạp tháng 09), S2 (nạp lũy tiến 09->10->11),
      # S3 (chạy lại khi không đổi), S4 (cập nhật 1 file ngày Bybit tháng 10)
      # cho cả 2 phương án ("proposed_duckdb_parquet", "baseline_pandas_csv"), lấy mẫu RSS mỗi 25ms bằng thread psutil.
      # Đồng thời xuất bảng so sánh dung lượng & tỷ lệ nén (codec ∈ {"csv", "parquet_snappy", "parquet_zstd"}, bytes, ratio_vs_csv)
      # sang compression_csv (mặc định out_csv.with_name("compression_benchmark.csv")) và vẽ biểu đồ sang out_chart (.png).
  ```

  - Cột bắt buộc của `out_csv`: `scenario, approach, repeat, files_loaded, rows_loaded, elapsed_sec, throughput_rows_per_sec, peak_rss_mb, storage_mb`.

- [ ] **Step 1: Viết failing smoke test cho `run_benchmark_suite` (`repeats=1` trên dữ liệu mô phỏng 3 tháng)**

```python
# 03. Kiểm thử và Đối soát/03. Pytest suites/test_step7_benchmark.py
from pathlib import Path
from src.bench.runner import run_benchmark_suite

def test_benchmark_s1_to_s4_compares_proposed_vs_baseline(sample_config, make_binance_zip, make_bybit_gz, tmp_path: Path):
    raw_bz = sample_config.raw_dir / "binance"; raw_by = sample_config.raw_dir / "bybit"
    raw_bz.mkdir(parents=True, exist_ok=True); raw_by.mkdir(parents=True, exist_ok=True)
    for ym, ts_ms, ts_s in [("2025-09", 1756684800100, 1756684801.0),
                            ("2025-10", 1760054400100, 1760054401.0),
                            ("2025-11", 1761955200100, 1761955201.0)]:
        make_binance_zip(raw_bz / f"BTCUSDT-aggTrades-{ym}.zip", [(i, 115000.0 + i, 0.5, i, i, ts_ms + i * 1000, i % 2 == 0) for i in range(1, 51)])
        make_bybit_gz(raw_by / f"BTCUSDT{ym}-10.csv.gz", [(ts_s + i, "BTCUSDT", "Buy", 0.5, 115010.0 + i, "PlusTick", f"{ym}-{i}", 1.0, 0.5, 57505.0, 0) for i in range(1, 51)])

    csv_out = tmp_path / "bench.csv"; chart_out = tmp_path / "bench.png"; comp_out = tmp_path / "comp.csv"
    df = run_benchmark_suite(sample_config, repeats=1, symbols=("BTCUSDT",), out_csv=csv_out, out_chart=chart_out, compression_csv=comp_out)
    s3_prop = df[(df.scenario == "S3") & (df.approach == "proposed_duckdb_parquet")].iloc[0]
    s3_base = df[(df.scenario == "S3") & (df.approach == "baseline_pandas_csv")].iloc[0]
    assert s3_prop["files_loaded"] == 0 and s3_base["files_loaded"] > 0
    assert s3_prop["storage_mb"] < s3_base["storage_mb"]
    assert csv_out.exists() and chart_out.exists() and comp_out.exists()
```

- [ ] **Step 2: Chạy pytest xác nhận FAIL**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step7_benchmark.py" -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'src.bench.runner'`)

- [ ] **Step 3: Cài đặt `baseline_pandas.py`, `runner.py` và nối subcommand `bench` vào `main.py`**

Lưu ý trong `S4`: sao lưu file ngày Bybit tháng 10 ra bản tạm trước khi sửa 1 dòng để sau khi đo xong khôi phục nguyên trạng thư mục `raw_dir`.

- [ ] **Step 4: Chạy pytest xác nhận PASS**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step7_benchmark.py" -v`
Expected: `1 passed`

- [ ] **Step 5: Kịch bản chạy Benchmark đối chứng quy mô thực tế (`Perf-T7`)**

Chạy `python main.py bench --repeats 3` trên dữ liệu quy mô lớn (`>= 1.500.000` dòng phủ 3 tháng `2025-09`..`2025-11`, hoặc toàn bộ các tệp thật đã tải trong `data/raw/`), xuất kết quả vào `05. Benchmark và Báo cáo/`:
- `benchmark_results.csv` & bảng tóm tắt trung vị trong `per_task_perf_log.md` cho `S1`–`S4` (`proposed_duckdb_parquet` vs `baseline_pandas_csv`).
- `compression_benchmark.csv` (so sánh dung lượng & tỷ lệ nén `CSV` vs `Parquet Snappy` vs `Parquet ZSTD`).
- `benchmark_comparison.png` (biểu đồ so sánh thời gian, Peak RSS và dung lượng).
- **Ngưỡng kiểm chứng bắt buộc:** Ở `S2`, `Parquet ZSTD` nhỏ hơn `CSV` của baseline **`>= 8×`**; ở `S3` (chạy lại không đổi), phương án đề xuất (`0` file nạp lại) nhanh hơn `baseline_pandas_csv` **`>= 15×`** và tốn ít `Peak RSS` hơn rõ rệt.

- [ ] **Step 6: Commit**

```powershell
git add "02. Pipeline ETL/src/bench" "02. Pipeline ETL/main.py" "03. Kiểm thử và Đối soát/03. Pytest suites/test_step7_benchmark.py" "05. Benchmark và Báo cáo"
git commit -m "feat(step7): benchmark harness comparing DuckDB+Parquet incremental vs Pandas+CSV full reload"
```

---

### Task 8: Bước 8 – Phân tích Định lượng DA 3 hồi, Cửa sổ 10/10/2025, Kiểm định thống kê & Bàn giao Power BI / Clean Rerun (`shock_analysis.py`, `README.md`, `clean_rerun.ps1`)

**Files:**

- Create: `02. Pipeline ETL/src/analytics/__init__.py`
- Create: `02. Pipeline ETL/src/analytics/shock_analysis.py`
- Modify: `02. Pipeline ETL/main.py` (nối subcommand `analyze`)
- Create: `scripts/clean_rerun.ps1`
- Create: `README.md`
- Test: `03. Kiểm thử và Đối soát/03. Pytest suites/test_step8_shock_analysis.py`

**Interfaces:**

- Consumes: 3 file Parquet trong `cfg.mart_dir` (`Task 4`)
- Produces in `src/analytics/shock_analysis.py`:
  ```python
  @dataclass(frozen=True)
  class ShockAnalysisOutputs:
      phase_summary_csv: Path          # Trung bình, trung vị, P95, P99 spread_bps, RV, TFI & độ nhạy phí 5 / 10.5 / 20 bps theo (symbol, phase)
      oct10_windows_csv: Path          # Giải phẫu 4 khung giờ ngày 2025-10-10 + Volume Spike Ratio so với trung vị Hồi 1
      hypothesis_tests_csv: Path       # Kiểm định Kruskal-Wallis (3 hồi) & Mann-Whitney U (Hồi 2 vs Hồi 1) cho |spread_bps| và RV
      lead_lag_csv: Path               # Tương quan chéo lợi suất log 1m giữa Binance và Bybit với lag k ∈ [-5, +5] phút trong Hồi 2
      markdown_summary: Path           # Báo cáo tổng hợp số liệu sẵn sàng đưa vào Chương Kết quả & đối chiếu Power BI

  def run_shock_analysis(cfg: PipelineConfig, out_dir: Path) -> ShockAnalysisOutputs: ...
  ```

  - Quy ước dấu `lead_lag`: `corr(return_binance[t], return_bybit[t + lag])` với `lag > 0` đạt cực đại nghĩa là **Binance dẫn giá trước Bybit `lag` phút**; `lag < 0` đạt cực đại nghĩa là **Bybit dẫn giá trước**.
- Produces in `scripts/clean_rerun.ps1`: tạo môi trường ảo sạch `.venv_clean`, cài `requirements.txt`, chạy toàn bộ `pytest`, sinh landing demo 3 tháng và chạy trọn luồng `probe` → `run` → `reconcile` → `bench` → `analyze`, kiểm tra đủ 3 file Parquet tầng Mart cho Power BI rồi in `CLEAN RERUN: PASS`.

- [ ] **Step 1: Viết failing test kiểm chứng độ nhạy ngưỡng phí `5 / 10.5 / 20 bps`, `Volume Spike Ratio`, kiểm định `Kruskal-Wallis` và phát hiện sàn dẫn giá `lead_lag`**

```python
# 03. Kiểm thử và Đối soát/03. Pytest suites/test_step8_shock_analysis.py
import pandas as pd
from pathlib import Path
from src.pipeline import run_pipeline
from src.analytics.shock_analysis import run_shock_analysis

def test_shock_analysis_exports_all_tables_and_detects_phase_shift(
    sample_config, make_binance_zip, make_bybit_gz, tmp_path: Path
):
    raw_bz = sample_config.raw_dir / "binance"; raw_by = sample_config.raw_dir / "bybit"
    raw_bz.mkdir(parents=True, exist_ok=True); raw_by.mkdir(parents=True, exist_ok=True)

    # Hồi 1 (2025-09-10): spread nhỏ (~1 bps), khối lượng nhỏ (1 BTC/phút)
    bz_sep = [(i, 110000.0 + (i % 5) * 10, 1.0, i, i, 1757462400000 + i * 60000, False) for i in range(20)]
    by_sep = [(1757462401.0 + i * 60, "BTCUSDT", "Buy", 1.0, 110011.0 + (i % 5) * 10, "PlusTick", f"s-{i}", 1.0, 1.0, 110011.0, 0) for i in range(20)]
    # Hồi 2 (2025-10-10 20:55..21:14 UTC): spread lớn (~25 bps > 20 bps), khối lượng đột biến (30 BTC/phút, SELL áp đảo)
    bz_oct = [(100 + i, 105000.0 - i * 200, 30.0, i, i, 1760129700000 + i * 60000, True) for i in range(20)]
    by_oct = [(1760129701.0 + i * 60, "BTCUSDT", "Sell", 30.0, 105265.0 - i * 200, "MinusTick", f"o-{i}", 1.0, 30.0, 3157950.0, 0) for i in range(20)]
    # Hồi 3 (2025-11-10): spread trung bình (~8 bps)
    bz_nov = [(200 + i, 92000.0 + (i % 4) * 20, 2.0, i, i, 1762732800000 + i * 60000, False) for i in range(20)]
    by_nov = [(1762732801.0 + i * 60, "BTCUSDT", "Buy", 2.0, 92073.6 + (i % 4) * 20, "PlusTick", f"n-{i}", 1.0, 2.0, 184147.2, 0) for i in range(20)]

    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-09.zip", bz_sep)
    make_bybit_gz(raw_by / "BTCUSDT2025-09-10.csv.gz", by_sep)
    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-10.zip", bz_oct)
    make_bybit_gz(raw_by / "BTCUSDT2025-10-10.csv.gz", by_oct)
    make_binance_zip(raw_bz / "BTCUSDT-aggTrades-2025-11.zip", bz_nov)
    make_bybit_gz(raw_by / "BTCUSDT2025-11-10.csv.gz", by_nov)

    run_pipeline(sample_config, from_ym="2025-09", to_ym="2025-11", symbols=("BTCUSDT",))
    out = run_shock_analysis(sample_config, tmp_path / "analytics_out")

    phases = pd.read_csv(out.phase_summary_csv).set_index("phase")
    assert phases.loc["2_shock", "pct_above_10_5bps"] > phases.loc["1_normal", "pct_above_10_5bps"]
    assert phases.loc["2_shock", "pct_above_5bps"] >= phases.loc["2_shock", "pct_above_10_5bps"] >= phases.loc["2_shock", "pct_above_20bps"]

    ht = pd.read_csv(out.hypothesis_tests_csv)
    assert (ht["p_value"] < 0.01).any()
    assert out.oct10_windows_csv.exists() and out.lead_lag_csv.exists() and out.markdown_summary.exists()
```

- [ ] **Step 2: Chạy pytest xác nhận FAIL**

Run: `pytest "../03. Kiểm thử và Đối soát/03. Pytest suites/test_step8_shock_analysis.py" -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'src.analytics.shock_analysis'`)

- [ ] **Step 3: Cài đặt `src/analytics/shock_analysis.py`, nối subcommand `analyze` vào `main.py`, viết `README.md` (kèm hướng dẫn `Get Data -> Parquet` trong Power BI Desktop) và `scripts/clean_rerun.ps1`**
- [ ] **Step 4: Chạy toàn bộ pytest xác nhận PASS**

Run: `pytest -v`
Expected: 100% test PASS.

- [ ] **Step 5: Kịch bản kiểm thử hiệu năng phân tích DA 3 tháng & End-to-End Clean Rerun (`Perf-T8`)**

1. Dùng `measure_perf` chạy `run_shock_analysis` trên bộ Mart quy mô 3 tháng (`~131.040` khung phút × 2 cặp = `~262.080` dòng Mart), ghi vào `05. Benchmark và Báo cáo/per_task_perf_log.md` và `shock_analysis_summary.md`.
   - **Thống kê bắt buộc in rõ:** Trung vị & `P95/P99` của `spread_bps` theo 3 hồi; tỷ lệ vượt phí ở 3 ngưỡng `5 / 10,5 / 20 bps`; giá trị `H-statistic` & `p-value` của kiểm định `Kruskal-Wallis`; độ trễ `lag` có tương quan chéo cực đại giữa Binance và Bybit; hệ số `Volume Spike Ratio` của cửa sổ `20:50–21:30 UTC` ngày `10/10/2025`.
   - **Ngưỡng đạt:** Toàn bộ `run_shock_analysis` hoàn tất trong **`< 3,0s`** với `peak_rss_delta_mb <= 200 MB`.
2. Chạy `powershell -ExecutionPolicy Bypass -File scripts/clean_rerun.ps1` bấm giờ tổng thời gian tái lập từ môi trường trắng đến khi xuất đủ 3 bảng Parquet cho Power BI. Dòng cuối bắt buộc in `CLEAN RERUN: PASS`.

- [ ] **Step 6: Commit**

```powershell
git add "02. Pipeline ETL/src/analytics" "02. Pipeline ETL/main.py" "03. Kiểm thử và Đối soát/03. Pytest suites/test_step8_shock_analysis.py" scripts/clean_rerun.ps1 README.md "05. Benchmark và Báo cáo"
git commit -m "feat(step8): 3-phase shock analytics, hypothesis tests, lead-lag, Power BI guide and clean rerun script"
```
