$ErrorActionPreference = "Stop"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$env:PYTHONIOENCODING = "utf-8"

$sw = [System.Diagnostics.Stopwatch]::StartNew()
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$PipelineRoot = Join-Path $ProjectRoot "02. Pipeline ETL"
$VenvDir = Join-Path $ProjectRoot ".venv_clean"
$TempWork = Join-Path $env:TEMP ("da_de01_clean_rerun_" + [guid]::NewGuid().ToString("N").Substring(0, 8))

function Invoke-Checked {
    param(
        [string]$Label,
        [scriptblock]$Action
    )
    Write-Host "=== [$Label] ===" -ForegroundColor Cyan
    & $Action
    if ($LASTEXITCODE -ne 0) {
        throw "Buoc '$Label' that bai voi exit code $LASTEXITCODE"
    }
}

try {
    if (Test-Path $VenvDir) {
        Remove-Item -Recurse -Force $VenvDir
    }
    New-Item -ItemType Directory -Force -Path $TempWork | Out-Null

    Invoke-Checked "1. Tao moi truong ao sach (.venv_clean)" {
        python -m venv $VenvDir
    }

    $PyExe = Join-Path $VenvDir "Scripts\python.exe"
    $PytestExe = Join-Path $VenvDir "Scripts\pytest.exe"

    Invoke-Checked "2. Cai dat dependencies" {
        & $PyExe -m pip install --quiet --upgrade pip
        & $PyExe -m pip install --quiet -r (Join-Path $PipelineRoot "requirements.txt")
    }

    Push-Location $PipelineRoot
    try {
        Invoke-Checked "3. Chay toan bo bo kiem thu pytest" {
            & $PytestExe -v
        }

        $RawDir = Join-Path $TempWork "raw"
        $StagingDir = Join-Path $TempWork "staging"
        $MartDir = Join-Path $TempWork "mart"
        $QuarantineDir = Join-Path $TempWork "quarantine"
        $DbPath = Join-Path $TempWork "etl_manifest.duckdb"
        $ReportsDir = Join-Path $TempWork "reports"
        $CfgPath = Join-Path $TempWork "clean_config.yaml"
        $SeedScript = Join-Path $TempWork "seed_demo.py"

        New-Item -ItemType Directory -Force -Path $RawDir, $StagingDir, $MartDir, $QuarantineDir, $ReportsDir | Out-Null

        # Sinh du lieu demo 3 thang (2025-09, 2025-10, 2025-11) cho BTCUSDT & SOLUSDT trong thu muc tam
        $SeedCode = @'
import csv
import gzip
import io
import sys
import zipfile
from pathlib import Path

raw_dir = Path(sys.argv[1])
bz_dir = raw_dir / "binance"
by_dir = raw_dir / "bybit"
bz_dir.mkdir(parents=True, exist_ok=True)
by_dir.mkdir(parents=True, exist_ok=True)

# 3 moc ngay dai dien 3 hoi: 2025-09-10 (Hoi 1), 2025-10-10 20:50 UTC (Hoi 2), 2025-11-10 (Hoi 3)
specs = [
    ("2025-09", "2025-09-10", 1757462400000, 110000.0, 1.0, False, 110011.0),
    ("2025-10", "2025-10-10", 1760129400000, 105000.0, 20.0, True, 105260.0),
    ("2025-11", "2025-11-10", 1762732800000, 92000.0, 2.0, False, 92075.0),
]

for sym_idx, symbol in enumerate(["BTCUSDT", "SOLUSDT"]):
    scale = 1.0 if symbol == "BTCUSDT" else 0.002
    for m_idx, (ym, day_str, base_ms, p0, qty, is_sell, by_p0) in enumerate(specs):
        bz_zip = bz_dir / f"{symbol}-aggTrades-{ym}.zip"
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(["agg_trade_id", "price", "quantity", "first_trade_id", "last_trade_id", "transact_time", "is_buyer_maker"])
        for i in range(30):
            tid = sym_idx * 10000 + m_idx * 1000 + i
            px = round((p0 + (i % 5) * 15 - (i * 50 if ym == "2025-10" else 0)) * scale, 4)
            w.writerow([tid, px, qty, tid, tid, base_ms + i * 60000, "true" if is_sell else "false"])
        with zipfile.ZipFile(bz_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(f"{symbol}-aggTrades-{ym}.csv", buf.getvalue().encode("utf-8"))

        by_gz = by_dir / f"{symbol}{day_str}.csv.gz"
        with gzip.open(by_gz, "wt", encoding="utf-8", newline="") as gz:
            w = csv.writer(gz, lineterminator="\n")
            w.writerow(["timestamp", "symbol", "side", "size", "price", "tickDirection", "trdMatchID", "grossValue", "homeNotional", "foreignNotional", "RPI"])
            for i in range(30):
                ts_sec = (base_ms + i * 60000) / 1000.0 + 1.0
                px = round((by_p0 + (i % 5) * 15 - (i * 50 if ym == "2025-10" else 0)) * scale, 4)
                side = "Sell" if is_sell else "Buy"
                w.writerow([ts_sec, symbol, side, qty, px, "PlusTick", f"{symbol}-{ym}-{i}", 1.0, qty, round(qty * px, 4), 0])
'@
        Set-Content -Path $SeedScript -Value $SeedCode -Encoding UTF8

        Invoke-Checked "4. Sinh du lieu demo 3 thang (BTCUSDT & SOLUSDT)" {
            & $PyExe $SeedScript $RawDir
        }

        $BaseCfgText = Get-Content -Path (Join-Path $PipelineRoot "config\pipeline_config.yaml") -Raw -Encoding UTF8
        $NewPathsBlock = @"
paths:
  raw_dir: '$($RawDir -replace "\\", "/")'
  staging_dir: '$($StagingDir -replace "\\", "/")'
  mart_dir: '$($MartDir -replace "\\", "/")'
  quarantine_dir: '$($QuarantineDir -replace "\\", "/")'
  db_path: '$($DbPath -replace "\\", "/")'
"@
        $CfgContent = $BaseCfgText -replace "(?s)^paths:.*?(?=\r?\nscope:)", $NewPathsBlock
        Set-Content -Path $CfgPath -Value $CfgContent -Encoding UTF8

        Invoke-Checked "5. Chay probe" {
            & $PyExe main.py --config $CfgPath probe --dir $RawDir --out (Join-Path $ReportsDir "probe_report.md")
        }

        Invoke-Checked "6. Chay run (2025-09..2025-11)" {
            & $PyExe main.py --config $CfgPath run --from 2025-09 --to 2025-11 --mode full --symbols BTCUSDT SOLUSDT
        }

        Invoke-Checked "7. Chay reconcile" {
            & $PyExe main.py --config $CfgPath reconcile
        }

        Invoke-Checked "8. Chay bench (repeats=1)" {
            & $PyExe main.py --config $CfgPath bench --repeats 1 --symbols BTCUSDT --raw-dir $RawDir --out-dir $ReportsDir
        }

        Invoke-Checked "9. Chay analyze" {
            & $PyExe main.py --config $CfgPath analyze --out-dir $ReportsDir
        }

        $RequiredFiles = @(
            (Join-Path $MartDir "mart_market_1m.parquet"),
            (Join-Path $MartDir "mart_cross_venue_1m.parquet"),
            (Join-Path $MartDir "mart_session_1h.parquet"),
            (Join-Path $ReportsDir "shock_analysis_summary.md")
        )
        foreach ($f in $RequiredFiles) {
            if (-not (Test-Path $f) -or ((Get-Item $f).Length -le 0)) {
                throw "Thieu hoac rong tep dau ra bat buoc: $f"
            }
        }
    }
    finally {
        Pop-Location
    }

    $sw.Stop()
    Write-Host ("Tong thoi gian Clean Rerun: {0:N2}s" -f $sw.Elapsed.TotalSeconds) -ForegroundColor Green
    Write-Host "CLEAN RERUN: PASS"
}
finally {
    if (Test-Path $TempWork) {
        Remove-Item -Recurse -Force $TempWork -ErrorAction SilentlyContinue
    }
    if (Test-Path $VenvDir) {
        Remove-Item -Recurse -Force $VenvDir -ErrorAction SilentlyContinue
    }
}
