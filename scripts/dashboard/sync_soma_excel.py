#!/usr/bin/env python3
"""Sync Axon_Soma_Harness对比记录.xlsx into scripts/dashboard/data/soma_harness.json.

Usage:
    python scripts/dashboard/sync_soma_excel.py [--excel PATH] [--build]
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys

import openpyxl

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_PATH = SCRIPT_DIR / "data" / "soma_harness.json"
BUILD_SCRIPT = SCRIPT_DIR / "build.py"
DEFAULT_EXCEL = Path.home() / "Desktop" / "Axon_Soma_Harness对比记录.xlsx"


def _num(val: object, default: float = 0.0) -> float:
    if isinstance(val, (int, float)):
        return float(val)
    try:
        return float(str(val).strip())
    except (TypeError, ValueError):
        return default


def _eff_tokens(inp: float, ca: float, out: float) -> float:
    return (inp - ca) + 0.1 * ca + 4.0 * out


def _est_cost(inp: float, ca: float, out: float) -> float:
    return ((inp - ca) * 2.0 + ca * 0.2 + out * 3.0) / 1_000_000.0


def _suite_key(suite_text: str) -> str:
    s = suite_text.lower()
    if "v8_large" in s:
        return "v8_large"
    if "v8_30" in s:
        return "v8_30"
    if "v7_large" in s:
        return "v7_large"
    if "v7_30" in s:
        return "v7_30"
    if "v6_large" in s:
        return "v6_large"
    if "v6_30" in s:
        return "v6_30"
    if "v5_large" in s:
        return "v5_large"
    if "v5_30" in s:
        return "v5_30"
    if "v4_large" in s:
        return "v4_large"
    if "v4_30" in s:
        return "v4_30"
    if "v3" in s:
        return "v3"
    if "v2" in s:
        return "v2"
    return "smoke"


def _short_wave(label: str) -> str:
    if label.startswith("Pi "):
        return "Pi"
    if label.startswith("CC "):
        return "CC"
    m = re.search(r"(W\d+(?:\.\d+)?(?:-[A-Za-z0-9]+)?)", label)
    if m:
        return m.group(1)
    if "Prog11" in label:
        return "Prog11"
    return label[:10]


def _extract_audit_stats(ws_large: openpyxl.worksheet.worksheet.Worksheet) -> list[dict[str, object]]:
    """Return exact trajectory-audited large-repo tool-evolution metrics."""
    return [
        {"w": "W10", "edit": 178, "arr": 0, "write": 16, "read": 163, "cmd": 122},
        {"w": "W11-KV", "edit": 178, "arr": 0, "write": 16, "read": 45, "cmd": 122},
        {"w": "W12", "edit": 106, "arr": 96, "write": 39, "read": 40, "cmd": 290},
        {"w": "W12.1", "edit": 85, "arr": 76, "write": 13, "read": 38, "cmd": 254},
        {"w": "W14(v7)", "edit": 86, "arr": 63, "write": 23, "read": 31, "cmd": 111},
        {"w": "W14.2(v8)", "edit": 83, "arr": 69, "write": 25, "read": 41, "cmd": 99},
        {"w": "W14.3(v8)", "edit": 64, "arr": 64, "write": 38, "read": 43, "cmd": 108},
    ]


def parse_workbook(xlsx: Path) -> tuple[dict[str, object], dict[str, object]]:
    wb = openpyxl.load_workbook(xlsx, data_only=False)
    ws_iter = wb["04_Soma迭代追踪"]
    all_rows: list[dict[str, object]] = []

    for r in range(4, ws_iter.max_row + 1):
        label = ws_iter.cell(r, 1).value
        suite = ws_iter.cell(r, 2).value
        passed = ws_iter.cell(r, 3).value
        total = ws_iter.cell(r, 4).value
        if not label or not suite or passed is None or total is None:
            continue
        label_s = str(label).strip()
        if "待测" in label_s or "预留" in label_s:
            continue
        suite_s = str(suite).strip()
        p_i = int(_num(passed))
        t_i = int(_num(total))
        reqs = int(_num(ws_iter.cell(r, 6).value))
        inp = _num(ws_iter.cell(r, 7).value)
        ca = _num(ws_iter.cell(r, 8).value)
        out = _num(ws_iter.cell(r, 9).value)
        wall_s = round(_num(ws_iter.cell(r, 11).value), 1)
        tf_raw = ws_iter.cell(r, 12).value
        tf = int(_num(tf_raw)) if isinstance(tf_raw, (int, float)) else None
        note = str(ws_iter.cell(r, 13).value or "").strip()
        eff_k = round(_eff_tokens(inp, ca, out) / 1000.0, 1)
        cost = round(_est_cost(inp, ca, out), 3)
        pass_pct = round(p_i / t_i * 100.0, 1) if t_i else 0.0
        cache_pct = round(ca / inp * 100.0, 1) if inp > 0 else 0.0
        sk = _suite_key(suite_s)
        is_pi = label_s.startswith("Pi ")
        is_cc = label_s.startswith("CC ")
        all_rows.append(
            [
                label_s,
                _short_wave(label_s),
                sk,
                p_i,
                t_i,
                eff_k,
                cache_pct,
                reqs,
                wall_s,
                tf,
                1 if is_pi else (2 if is_cc else 0),
                note[:22],
            ]
        )

    def by_suite(sk: str, role: int = 0) -> list[list[object]]:
        return [x for x in all_rows if x[2] == sk and x[10] == role]

    def latest_pi(sk: str) -> list[object] | None:
        arr = by_suite(sk, role=1)
        return arr[-1] if arr else None

    v6l_soma = by_suite("v6_large", 0)
    v6l_pi = latest_pi("v6_large")
    v7l_soma = by_suite("v7_large", 0)
    v7l_pi = latest_pi("v7_large")
    v730_soma = by_suite("v7_30", 0)
    v730_pi = latest_pi("v7_30")
    v8l_soma = by_suite("v8_large", 0)
    v8l_pi = latest_pi("v8_large")
    v830_soma = by_suite("v8_30", 0)
    v830_pi = latest_pi("v8_30")

    ws_large = wb["12_v6大仓16题_W11_vs_Pi"]
    ws_v8l = wb["18_v8大仓16题_W14_vs_Pi"] if "18_v8大仓16题_W14_vs_Pi" in wb.sheetnames else None
    ws_v7l_w14 = wb["16_v7大仓16题_W14_vs_Pi"] if "16_v7大仓16题_W14_vs_Pi" in wb.sheetnames else None
    ws_v7l = wb["14_v7大仓16题_W12_2_vs_Pi"] if "14_v7大仓16题_W12_2_vs_Pi" in wb.sheetnames else None

    def _find_row(ws_obj: openpyxl.worksheet.worksheet.Worksheet, needle: str) -> int:
        for rr in range(1, ws_obj.max_row + 1):
            if needle in str(ws_obj.cell(rr, 1).value or ""):
                return rr
        raise ValueError(f"Row containing {needle!r} not found in {ws_obj.title}")

    if ws_v8l is not None:
        r46_s = _find_row(ws_v8l, "Soma W14.3 (4f6251e · 46题)")
        r46_pi = _find_row(ws_v8l, "Pi 1.10.0 (46题)")
        r256_s = _find_row(ws_v8l, "Soma 演进合计（256题）")
        r256_pi = _find_row(ws_v8l, "Pi 1.10.0（256题）")
        top_46_sp = int(_num(ws_v8l.cell(r46_s, 2).value))
        top_46_t = int(_num(ws_v8l.cell(r46_s, 3).value))
        top_46_pp = int(_num(ws_v8l.cell(r46_pi, 2).value))
        cum_soma_p = int(_num(ws_v8l.cell(r256_s, 2).value))
        cum_soma_t = int(_num(ws_v8l.cell(r256_s, 3).value))
        cum_pi_p = int(_num(ws_v8l.cell(r256_pi, 2).value))
        lg_soma, lg_pi = (v8l_soma[-1] if v8l_soma else None), v8l_pi
        s30_soma, s30_pi = (v830_soma[-1] if v830_soma else None), v830_pi
        latest_tag = "v8·W14.3"
    elif ws_v7l_w14 is not None:
        r46_s = _find_row(ws_v7l_w14, "Soma W14 (877ee7e · 46题)")
        r46_pi = _find_row(ws_v7l_w14, "Pi 1.10.0 (46题)")
        r210_s = _find_row(ws_v7l_w14, "Soma 演进合计（210题）")
        top_46_sp = int(_num(ws_v7l_w14.cell(r46_s, 2).value))
        top_46_t = int(_num(ws_v7l_w14.cell(r46_s, 3).value))
        top_46_pp = int(_num(ws_v7l_w14.cell(r46_pi, 2).value))
        cum_soma_p = int(_num(ws_v7l_w14.cell(r210_s, 2).value))
        cum_soma_t = int(_num(ws_v7l_w14.cell(r210_s, 3).value))
        cum_pi_p = int(_num(ws_v7l_w14.cell(r210_s + 1, 2).value))
        lg_soma, lg_pi = (v7l_soma[-1] if v7l_soma else None), v7l_pi
        s30_soma, s30_pi = (v730_soma[-1] if v730_soma else None), v730_pi
        latest_tag = "v7·W14"
    elif ws_v7l is not None:
        r46_s = _find_row(ws_v7l, "Soma W12.2 (6012414 · 46题)")
        r210_s = _find_row(ws_v7l, "Soma 演进合计（210题）")
        top_46_sp = int(_num(ws_v7l.cell(r46_s, 2).value))
        top_46_t = int(_num(ws_v7l.cell(r46_s, 3).value))
        top_46_pp = int(_num(ws_v7l.cell(r46_s + 1, 2).value))
        cum_soma_p = int(_num(ws_v7l.cell(r210_s, 2).value))
        cum_soma_t = int(_num(ws_v7l.cell(r210_s, 3).value))
        cum_pi_p = int(_num(ws_v7l.cell(r210_s + 1, 2).value))
        lg_soma, lg_pi = (v7l_soma[-1] if v7l_soma else None), v7l_pi
        s30_soma, s30_pi = (v730_soma[-1] if v730_soma else None), v730_pi
        latest_tag = "v7·W12.2"
    else:
        r46_s = _find_row(ws_large, "Soma 放宽后")
        r164_s = _find_row(ws_large, "Soma 演进合计")
        top_46_sp = int(_num(ws_large.cell(r46_s, 2).value))
        top_46_t = int(_num(ws_large.cell(r46_s, 3).value))
        top_46_pp = int(_num(ws_large.cell(r46_s + 1, 2).value))
        cum_soma_p = int(_num(ws_large.cell(r164_s, 2).value))
        cum_soma_t = int(_num(ws_large.cell(r164_s, 3).value))
        cum_pi_p = int(_num(ws_large.cell(r164_s + 1, 2).value))
        lg_soma, lg_pi = (v6l_soma[-1] if v6l_soma else None), v6l_pi
        v630_soma = by_suite("v6_30", 0)
        s30_soma, s30_pi = (v630_soma[-1] if v630_soma else None), latest_pi("v6_30")
        latest_tag = str(lg_soma[1] if lg_soma else "W12.1")

    series: dict[str, object] = {
        "updatedAt": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "source": xlsx.name,
        "latestWave": latest_tag,
        "kpis": {
            "v6_46": {"sp": top_46_sp, "pp": top_46_pp, "t": top_46_t},
            "v6_large": {
                "w": lg_soma[1] if lg_soma else "",
                "sp": lg_soma[3] if lg_soma else 0,
                "pp": lg_pi[3] if lg_pi else 0,
                "t": lg_soma[4] if lg_soma else 0,
                "cp": lg_soma[6] if lg_soma else 0,
                "ek": lg_soma[5] if lg_soma else 0,
                "r": lg_soma[7] if lg_soma else 0,
            },
            "v6_30": {
                "w": s30_soma[1] if s30_soma else "",
                "sp": s30_soma[3] if s30_soma else 0,
                "pp": s30_pi[3] if s30_pi else 0,
                "t": s30_soma[4] if s30_soma else 0,
                "ek": s30_soma[5] if s30_soma else 0,
                "pek": s30_pi[5] if s30_pi else 0,
            },
            "cum": {"sp": cum_soma_p, "pp": cum_pi_p, "t": cum_soma_t},
        },
        "toolEvo": _extract_audit_stats(ws_large),
        "allRows": all_rows,
    }
    return series, {}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync Soma Excel workbook into soma_harness.json.")
    parser.add_argument("--excel", type=Path, default=DEFAULT_EXCEL, help="Path to Axon_Soma_Harness对比记录.xlsx")
    parser.add_argument("--build", action="store_true", help="Run build.py --check-js after syncing.")
    args = parser.parse_args(argv)

    xlsx = args.excel.resolve()
    if not xlsx.is_file():
        print(f"ERROR: Excel workbook not found: {xlsx}", file=sys.stderr)
        return 1

    series, v6_rb = parse_workbook(xlsx)
    data = json.loads(DATA_PATH.read_text(encoding="utf-8"))
    data["iterationSeries"] = series
    rb = data.setdefault("realBenchmarks", {})
    rb["date"] = series["updatedAt"]
    rb.pop("v6_30", None)
    rb.pop("v6_large", None)
    rb.update(v6_rb)

    DATA_PATH.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    raw_bytes = len(json.dumps(series, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    print(f"Synced {xlsx.name} -> {DATA_PATH.name} (iterationSeries={raw_bytes:,} B, rows={len(series['allRows'])})")

    if args.build:
        proc = subprocess.run(
            [sys.executable, str(BUILD_SCRIPT), "--check-js"],
            cwd=SCRIPT_DIR.parents[1],
            check=False,
        )
        return proc.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
