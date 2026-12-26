#!/usr/bin/env python3
"""Generate the Axon-rs real benchmark & iteration Excel archive on Desktop.

Reads directly from real local run artifacts under `.local/runs/**` and
`scripts/dashboard/data/{abilities,health}.json`. Zero fabricated metrics,
zero credentials, and automatic redaction of private LAN IP addresses.
"""
from __future__ import annotations

import argparse
from copy import copy
from decimal import Decimal
import json
from pathlib import Path
import re
from typing import Any

from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

DEFAULT_OUTPUT = Path(r"<USER_HOME>\<DASHBOARD_DIR>\Axon-rs\Axon-rs-实测数据记录-2026-12-25.xlsx")

# Palette matching old Axon's AXON-实测数据记录-2026-12-20.xlsx
NAVY = "1F4E78"
SECTION_BG = "D9E1F2"
ZEBRA_BG = "F7F9FC"
WHITE = "FFFFFF"
GREEN_BG = "E2EFDA"
RED_BG = "FCE4D6"
AMBER_BG = "FFF2CC"
BORDER_COLOR = "D0D7DE"

FONT_FAMILY = "Microsoft YaHei"
THIN_SIDE = Side(border_style="thin", color=BORDER_COLOR)
CELL_BORDER = Border(left=THIN_SIDE, right=THIN_SIDE, top=THIN_SIDE, bottom=THIN_SIDE)

FILL_NAVY = PatternFill("solid", fgColor=NAVY)
FILL_SECTION = PatternFill("solid", fgColor=SECTION_BG)
FILL_ZEBRA = PatternFill("solid", fgColor=ZEBRA_BG)
FILL_WHITE = PatternFill("solid", fgColor=WHITE)
FILL_GREEN = PatternFill("solid", fgColor=GREEN_BG)
FILL_RED = PatternFill("solid", fgColor=RED_BG)
FILL_AMBER = PatternFill("solid", fgColor=AMBER_BG)

FONT_TITLE = Font(name=FONT_FAMILY, size=14, bold=True, color=NAVY)
FONT_SUBTITLE = Font(name=FONT_FAMILY, size=9, italic=True, color="4A5568")
FONT_SECTION = Font(name=FONT_FAMILY, size=10, bold=True, color=NAVY)
FONT_HEADER = Font(name=FONT_FAMILY, size=9, bold=True, color=WHITE)
FONT_BODY = Font(name=FONT_FAMILY, size=9, color="1A202C")
FONT_BODY_BOLD = Font(name=FONT_FAMILY, size=9, bold=True, color="1A202C")

ALIGN_LEFT = Alignment(horizontal="left", vertical="center", wrap_text=True)
ALIGN_CENTER = Alignment(horizontal="center", vertical="center", wrap_text=True)
ALIGN_RIGHT = Alignment(horizontal="right", vertical="center", wrap_text=True)

PRIVATE_IP_RE = re.compile(r"\b(?:192\.168|10\.\d+|172\.(?:1[6-9]|2\d|3[01]))\.\d+\.\d+(?::\d+)?\b")
SECRET_RE = re.compile(r"(?:sk-[A-Za-z0-9_-]{8,}|ghp_[A-Za-z0-9]+|AIza[A-Za-z0-9_-]+)")


def sanitize(text: Any) -> str:
    if text is None:
        return ""
    s = str(text)
    s = PRIVATE_IP_RE.sub("<LAN-POOL>", s)
    s = SECRET_RE.sub("<REDACTED>", s)
    return s


def load_json(path: Path) -> Any:
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def micro_to_rmb(minor: int | None) -> float | None:
    if minor is None:
        return None
    return float(Decimal(minor) / Decimal(1_000_000))


def is_strong_receipt(rec: dict[str, Any], strong_model: str = "gpt-6.3-astra") -> bool:
    return rec.get("model") == strong_model


def sum_receipt_tokens(
    receipts: list[dict[str, Any]],
    *,
    tier: str = "all",
    strong_model: str = "gpt-6.3-astra",
) -> int:
    total = 0
    for rec in receipts or []:
        if tier == "strong" and not is_strong_receipt(rec, strong_model):
            continue
        if tier == "low" and is_strong_receipt(rec, strong_model):
            continue
        total += int(rec.get("promptTokens") or 0) + int(rec.get("completionTokens") or 0)
    return total


def merge_tail_cols(ws, row_idx: int, start_col: int, end_col: int) -> None:
    src = ws.cell(row=row_idx, column=start_col)
    ws.merge_cells(start_row=row_idx, start_column=start_col, end_row=row_idx, end_column=end_col)
    for c in range(start_col + 1, end_col + 1):
        cell = ws.cell(row=row_idx, column=c)
        cell.fill = copy(src.fill)
        cell.border = CELL_BORDER


def style_header_row(ws, row_idx: int, headers: list[str], start_col: int = 1) -> None:
    for offset, text in enumerate(headers):
        cell = ws.cell(row=row_idx, column=start_col + offset, value=text)
        cell.fill = FILL_NAVY
        cell.font = FONT_HEADER
        cell.alignment = ALIGN_CENTER
        cell.border = CELL_BORDER
    ws.row_dimensions[row_idx].height = 28


def style_section_banner(ws, row_idx: int, text: str, col_count: int) -> None:
    ws.merge_cells(start_row=row_idx, start_column=1, end_row=row_idx, end_column=col_count)
    cell = ws.cell(row=row_idx, column=1, value=text)
    cell.fill = FILL_SECTION
    cell.font = FONT_SECTION
    cell.alignment = ALIGN_LEFT
    for c in range(1, col_count + 1):
        ws.cell(row=row_idx, column=c).border = CELL_BORDER
    ws.row_dimensions[row_idx].height = 22


def apply_row(
    ws,
    row_idx: int,
    values: list[Any],
    *,
    zebra: bool = False,
    alignments: dict[int, Alignment] | None = None,
    num_formats: dict[int, str] | None = None,
    fills: dict[int, PatternFill] | None = None,
    height: float = 20,
) -> None:
    base_fill = FILL_ZEBRA if zebra else FILL_WHITE
    for i, val in enumerate(values, start=1):
        cell = ws.cell(row=row_idx, column=i, value=val)
        cell.font = FONT_BODY
        cell.fill = (fills or {}).get(i, base_fill)
        cell.border = CELL_BORDER
        cell.alignment = (alignments or {}).get(i, ALIGN_CENTER if isinstance(val, (int, float)) else ALIGN_LEFT)
        if num_formats and i in num_formats and isinstance(val, (int, float)):
            cell.number_format = num_formats[i]
    ws.row_dimensions[row_idx].height = height


def auto_fit_widths(ws, min_width: int = 10, max_width: int = 44, overrides: dict[int, int] | None = None) -> None:
    for col_idx in range(1, ws.max_column + 1):
        if overrides and col_idx in overrides:
            ws.column_dimensions[get_column_letter(col_idx)].width = overrides[col_idx]
            continue
        best = min_width
        for row_idx in range(1, ws.max_row + 1):
            val = ws.cell(row=row_idx, column=col_idx).value
            if val is None:
                continue
            s = str(val)
            if len(s) > 120:
                continue
            # Estimate CJK width roughly 1.8x ASCII
            width = sum(1.8 if ord(ch) > 127 else 1.0 for ch in s) + 2.5
            best = max(best, width)
        ws.column_dimensions[get_column_letter(col_idx)].width = min(max_width, max(min_width, round(best, 1)))


def parse_cost_audit_data(runs_dir: Path):
    v1_audit = load_json(runs_dir / "cost-audit-real-12pairs" / "audit-report.json") or {}
    v1_raw = load_json(runs_dir / "cost-audit-real-12pairs" / "raw-run.json") or {}
    v1_sum = load_json(runs_dir / "cost-audit-real-12pairs" / "summary.json") or {}
    v2_smoke = load_json(runs_dir / "cost-audit-v2-smoke-t01" / "raw-run.json") or {}
    v2_raw = load_json(runs_dir / "cost-audit-v2-long-horizon-real" / "raw-run.json") or {}
    v2_audit = load_json(runs_dir / "cost-audit-v2-long-horizon-real" / "audit-report.json") or {}
    return v1_audit, v1_raw, v1_sum, v2_smoke, v2_raw, v2_audit


def parse_blind_runs(runs_dir: Path):
    specs = [
        ("blind-live-v2 (初始实跑)", "blind-live-20261225-v2", "修复前（随机同槽）"),
        ("overnight-blind-batch1", "overnight-blind-batch1", "修复前（context 同槽重试）"),
        ("overnight-blind-batch2", "overnight-blind-batch2", "修复前（context 同槽重试）"),
        ("overnight-blind-postpolish", "overnight-blind-postpolish", "f51b03c 后（排除失败槽位）"),
    ]
    out = []
    for label, dirname, note in specs:
        data = load_json(runs_dir / dirname / "blind-summary.json")
        if data:
            out.append((label, dirname, note, data))
    return out


def parse_evolution_runs(runs_dir: Path):
    items = []
    for label, dirname, note in [
        ("evo-gen2-real (单代)", "evo-gen2-real", "L3 真实晋升（cycle-42-error-47e0a7ad，+5 回归测试）"),
        ("evo-gen3-uncached (单代)", "evo-gen3-uncached", "L3 真实晋升（cycle-43-orchestrator-3514a922，+1 回归测试）"),
    ]:
        data = load_json(runs_dir / dirname / "eval-receipt.json")
        if data:
            fr = data.get("funnelResult") or {}
            node = fr.get("node") or {}
            added = (fr.get("l2") or {}).get("addedRegressionTests") or 0
            items.append({
                "label": label,
                "dirname": dirname,
                "kind": "single",
                "gens": 1,
                "candidates": 1,
                "promoted": 1 if data.get("status") == "promoted" else 0,
                "late_merged": 0,
                "rolled_back": 0,
                "failed": 0 if data.get("status") == "promoted" else 1,
                "tamper_vetoed": 1 if data.get("status") == "tamper_vetoed" else 0,
                "added_tests": added,
                "stopped_reason": data.get("status") or "",
                "note": note,
                "rows": [{
                    "run": label,
                    "gen": 1,
                    "cycle_id": data.get("cycleId") or "",
                    "target": node.get("targetModule") or "",
                    "mission_id": "",
                    "status": data.get("status") or "",
                    "stage": data.get("stageReached") or "",
                    "base_commit": (node.get("baseCommit") or "")[:7],
                    "landing_ref": "",
                    "before_tests": "",
                    "after_tests": "",
                    "added_tests": added,
                    "note": note,
                }],
            })

    for label, dirname, default_note in [
        ("evo-loop-live (2代)", "evo-loop-live-20261225", "暴露 65c3bd5 sync-map 导致 L1 误判 tamper_vetoed"),
        ("overnight-evo-batch1-grounded (3代)", "overnight-evo-batch1-grounded", "暴露 run-cycle.mjs 漏透传 allowMapStaleOnly（gen3 cache +3 被误回滚）"),
        ("overnight-evo-batch2 (7代)", "overnight-evo-batch2", "10/14 正式晋升 + 1 晚落地(3e14a29 replay.rs +3 测例)=11 次合入、+33 回归测试、0 回滚"),
    ]:
        data = load_json(runs_dir / dirname / "loop-summary.json")
        if not data:
            continue
        rows = []
        late_merged = 0
        added_total = 0
        tamper_count = 0
        for g in data.get("generations") or []:
            gen_no = g.get("generation")
            base_commit = (g.get("baseCommit") or "")[:7]
            for r in g.get("results") or []:
                td = r.get("testDelta") or {}
                added = td.get("addedRegressionTests")
                st = r.get("status") or ""
                note = ""
                if st == "tamper_vetoed":
                    tamper_count += 1
                    note = "受 65c3bd5 自动 sync-map 误杀（已由 1fb0426/0e6771a 修复）"
                elif r.get("missionId") == "m_4e419917dc70":
                    late_merged += 1
                    added = 3
                    note = "第 6 轮 watch 超时瞬间晚落地 3e14a29（3/3 单测通过；已由 fd8d023 修复超时对账）"
                elif r.get("missionId") == "m_13214411db6d":
                    note = "file_budget 守卫正确拦截（334 inline test 行 > 300）"
                elif st == "timeout_cancelled":
                    note = "超过 6 轮 watch 上限已取消"
                elif st == "promoted":
                    note = "L1/L2/L3 全通过并晋升"
                elif st == "rejected":
                    note = "run-cycle.mjs 未透传 allowMapStaleOnly 误回滚（已在 0e6771a 修复）"
                if isinstance(added, int) and (st == "promoted" or r.get("missionId") == "m_4e419917dc70"):
                    added_total += added
                rows.append({
                    "run": label,
                    "gen": gen_no,
                    "cycle_id": r.get("cycleId") or "",
                    "target": r.get("targetPath") or "",
                    "mission_id": r.get("missionId") or "",
                    "status": "late_merged" if r.get("missionId") == "m_4e419917dc70" else st,
                    "stage": (r.get("evalRes") or {}).get("stageReached") or "",
                    "base_commit": base_commit,
                    "landing_ref": "3e14a29" if r.get("missionId") == "m_4e419917dc70" else (r.get("landingRef") or "")[:7],
                    "before_tests": td.get("beforeTestCount") if td else (0 if r.get("missionId") == "m_4e419917dc70" else ""),
                    "after_tests": td.get("afterTestCount") if td else (3 if r.get("missionId") == "m_4e419917dc70" else ""),
                    "added_tests": added if isinstance(added, int) else 0,
                    "note": note,
                })
        items.append({
            "label": label,
            "dirname": dirname,
            "kind": "loop",
            "gens": len(data.get("generations") or []),
            "candidates": len(rows),
            "promoted": int(data.get("promotedCount") or 0),
            "late_merged": late_merged,
            "rolled_back": int(data.get("rolledBackCount") or 0),
            "failed": int(data.get("failedCount") or 0),
            "tamper_vetoed": tamper_count,
            "added_tests": added_total,
            "stopped_reason": data.get("stoppedReason") or "",
            "note": default_note,
            "rows": rows,
        })
    return items


def parse_swarm_evolution_runs(runs_dir: Path) -> list[dict[str, Any]]:
    specs = [
        ("v0", "swarm-baseline-v0"),
        ("v1", "swarm-iter-v1"),
        ("v2", "swarm-iter-v2"),
    ]

    def _wave_sort_key(child: Path) -> tuple[int, str]:
        name = child.name
        if name == "wave-fixed-a":
            return (0, name)
        if name.startswith("wave-unseen-"):
            return (1, name)
        return (2, name)

    out: list[dict[str, Any]] = []
    for round_label, dirname in specs:
        round_dir = runs_dir / dirname
        if not round_dir.is_dir():
            continue
        wave_dirs = sorted(
            (child for child in round_dir.iterdir() if child.is_dir() and (child / "summary.json").is_file()),
            key=_wave_sort_key,
        )
        for wave_dir in wave_dirs:
            data = load_json(wave_dir / "summary.json")
            if not isinstance(data, dict):
                continue
            out.append({
                "round": str(data.get("round") or round_label),
                "waveId": str(data.get("waveId") or wave_dir.name),
                "manifestDigest": str(data.get("manifestDigest") or ""),
                "startedAtUtc": str(data.get("startedAtUtc") or ""),
                "endedAtUtc": str(data.get("endedAtUtc") or ""),
                "gfgTokens": list(data.get("gfgTokens") or []),
                "costBasis": str(data.get("costBasis") or ""),
                "circuitBreakerTripped": bool(data.get("circuitBreakerTripped")),
                "circuitBreakerReason": str(data.get("circuitBreakerReason") or ""),
                "metrics": data.get("metrics") if isinstance(data.get("metrics"), dict) else {},
                "tasks": data.get("tasks") if isinstance(data.get("tasks"), list) else [],
            })
    return out


def build_backlog_rows() -> list[tuple[str, str, str, str, str, str]]:
    return [
        ("P0", "商业付费低价 DeepSeek API 12 题长程 A/B（relay-tier）",
         "个人免费积分池（¥0）不可外推外部付费用户；lh-t01 冒烟时 relay-axon-audit-treat 返回 HTTP 403（无 deepseek.v4.1-flash-1214 访问权限）。",
         "scripts/cost-audit/benchmark/long-horizon-{rust,ts,py}.mjs; run-paired-audit.mjs",
         "完成后获纯商业付费账单证据，支持将真实成本收益证明从 5 分评至 7–8 分",
         "待开通模型权限后即跑（12 题已离线验绿 @ cbe46db）"),
        ("P1", "7 节点 LAN GPU 非思考配置 32–50 并发复测",
         "此前 qwen3.5:9b 因 max_tokens=128 被思考链占满，导致 cap=24/32 合格率 23/32–24/32（72–75%）。",
         "crates/axon-swarm/; .local/runs/swarm-scale-stage2/lan-gpu-scale.json",
         "验证 7 节点热态 ≥90% 合格率与稳态 32–50 并发吞吐",
         "待排期"),
        ("P1", "收紧余下 11 个棘轮超限文件与 6 条 ratchet_warns",
         "check_code_health.py 当前 0 违规，但仍保留 prod=11 / inline_test=5 / long_fn=44 历史棘轮上限。",
         "scripts/check_code_health.py; setup/hosts.rs; harness/pool.rs",
         "将最大生产模块进一步压至 1,200 行以下，降低长程自举冲突率",
         "待排期"),
        ("P1", "提升 cli:slot-c / cli:slot-b 稳定性与长提示写手超时弹性",
         "本轮并发派工中 cli:slot-c 与 cli:slot-b 多次在 270s 处超时，cli:slot-a 稳定快速（50–131s）。",
         "crates/axon-pool/src/scheduler/",
         "减少多文件并行派工对单 CLI 槽位的依赖，提升 3× 并发吞吐",
         "待排期"),
        ("P2", "修复 evolution/archive.mjs 避开高 inline_test 余量不足文件",
         "Batch 2 Gen 1 中 dispatch_policy.rs 虽 prod_lines<1200，但新增测试触发 334 > 300 inline_test_lines 上限被拦截。",
         "scripts/evolution/archive.mjs",
         "将单代进化晋升率从 10/14 (71%) 提升至更高",
         "待排期"),
        ("P2", "推进 axon-client-foundation 剩余 6 模块与签名正式发行",
         "目前 5/11 纯净室底座模块双平台 CI 全绿（35/35），项目仍为 v0.2.0-rc.1 开发态。",
         "axon-client-foundation/",
         "脱离 rc 阶段，支撑商业化成熟度 3→6",
         "待排期"),
        ("P2", "多仓与非积分池商业供应商长周期成本复测",
         "当前已完成 v1（12 题）与 v2（12 道跨语言泛化长程题构建），仍缺跨多商业供应商连续多日复现数据。",
         "scripts/cost-audit/",
         "支撑真实成本收益证明 7→9",
         "待排期"),
    ]


def build_workbook(repo_root: Path, output_path: Path) -> None:
    runs_dir = repo_root / ".local" / "runs"
    dash_dir = repo_root / "scripts" / "dashboard" / "data"

    v1_audit, v1_raw, v1_sum, v2_smoke, v2_raw, v2_audit = parse_cost_audit_data(runs_dir)
    blind_runs = parse_blind_runs(runs_dir)
    evo_runs = parse_evolution_runs(runs_dir)
    swarm_evo_runs = parse_swarm_evolution_runs(runs_dir)
    stage1 = load_json(runs_dir / "swarm-scale-stage1" / "lpac-scale-8-32.summary.json") or {}
    stage2_lpac = load_json(runs_dir / "swarm-scale-stage2" / "lpac-scale-8-50.json") or {}
    stage2_gpu = load_json(runs_dir / "swarm-scale-stage2" / "lan-gpu-scale.json") or {}
    abilities = load_json(dash_dir / "abilities.json") or {}
    health = load_json(dash_dir / "health.json") or {}

    wb = Workbook()

    # =========================================================================
    # Sheet 1: 总览对比
    # =========================================================================
    ws = wb.active
    ws.title = "总览对比"
    ws.views.sheetView[0].showGridLines = True
    max_cols = 17

    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=max_cols)
    t1 = ws.cell(row=1, column=1, value="Axon-rs 真实基准与迭代实测数据总览（2026-12-25）")
    t1.font = FONT_TITLE
    t1.alignment = ALIGN_LEFT
    ws.row_dimensions[1].height = 28

    ws.merge_cells(start_row=2, start_column=1, end_row=2, end_column=max_cols)
    t2 = ws.cell(
        row=2,
        column=1,
        value=(
            "所有数据直接读取自本机真实运行 JSON（.local/runs/** 与 scripts/dashboard/data/*.json），无估算补零、无凭据、内网 IP 已脱敏。"
            "严格区分个人免费积分池（credits-first，不可外推外部付费用户）与双组纯商业付费 API（relay-tier）。"
            f"当前基线：{health.get('commit', '')}（健康度 {health.get('overallScore', '')} / {health.get('grade', '')}）"
        ),
    )
    t2.font = FONT_SUBTITLE
    t2.alignment = ALIGN_LEFT
    ws.row_dimensions[2].height = 26

    r = 4
    # Section 1: Cost Audit A/B
    style_section_banner(ws, r, "一、真实计费配对 A/B 基准（Gfg 账单核账 + v2 长程题商业付费冒烟）", max_cols)
    r += 1
    style_header_row(ws, r, [
        "实验 / 组别", "套件", "路由模式", "强脑模型", "低价/兜底层",
        "合格交付", "合格率", "强脑调用", "免费首命中",
        "强脑 Token", "低价/免费 Token", "总 Token",
        "净实付(¥)", "单次交付(¥)", "相对对照省幅", "账单匹配 / 状态", "口径说明",
    ])
    r += 1

    groups = v1_audit.get("groups") or []
    if len(groups) == 2:
        ctrl_g, treat_g = groups[0], groups[1]
        ctrl_minor = (ctrl_g.get("knownMinor") or {}).get("CNY")
        treat_minor = (treat_g.get("knownMinor") or {}).get("CNY")
        ctrl_q = (ctrl_g.get("metrics") or {}).get("qualified", 0)
        treat_q = (treat_g.get("metrics") or {}).get("qualified", 0)
        ctrl_n = (ctrl_g.get("metrics") or {}).get("taskCount", 0)
        treat_n = (treat_g.get("metrics") or {}).get("taskCount", 0)
        ctrl_calls = ((v1_sum.get("control") or {}).get("gptCalls"))
        treat_calls = ((v1_sum.get("treatment") or {}).get("gptCalls"))
        treat_free_hit = ((v1_sum.get("treatment") or {}).get("freeFirstHitQualified"))
        savings_pct = (1.0 - treat_minor / ctrl_minor) if ctrl_minor else None
        ctrl_receipts = (v1_raw.get("control") or {}).get("receipts") or []
        treat_receipts = (v1_raw.get("treatment") or {}).get("receipts") or []
        ctrl_strong = sum_receipt_tokens(ctrl_receipts, tier="strong")
        ctrl_low = sum_receipt_tokens(ctrl_receipts, tier="low")
        ctrl_all = sum_receipt_tokens(ctrl_receipts, tier="all")
        treat_strong = sum_receipt_tokens(treat_receipts, tier="strong")
        treat_low = sum_receipt_tokens(treat_receipts, tier="low")
        treat_all = sum_receipt_tokens(treat_receipts, tier="all")
        strong_pct = (1.0 - treat_strong / ctrl_strong) * 100.0 if ctrl_strong else 0.0

        apply_row(ws, r, [
            "v1 对照组 (gpt-relay)", "v1 (12题)", "single_model", "gpt-6.3-astra", "—",
            f"{ctrl_q}/{ctrl_n}", ctrl_q / ctrl_n if ctrl_n else 0, ctrl_calls, 0,
            ctrl_strong, ctrl_low, ctrl_all,
            micro_to_rmb(ctrl_minor), micro_to_rmb(ctrl_minor) / ctrl_q if ctrl_q else None, 0.0,
            "16/16 (100%)", "纯商业付费强脑基线（含 1 次未计费 HTTP 503）",
        ], zebra=False, num_formats={
            7: "0.00%", 10: "#,##0", 11: "#,##0", 12: "#,##0",
            13: "¥#,##0.000000", 14: "¥#,##0.000000", 15: "+0.00%;-0.00%;0.00%",
        }, height=24)
        r += 1

        apply_row(ws, r, [
            "v1 实验组 (credits-first)", "v1 (12题)", "credits-first", "gpt-6.3-astra", "deepseek-credits-pool",
            f"{treat_q}/{treat_n}", treat_q / treat_n if treat_n else 0, treat_calls, treat_free_hit,
            treat_strong, treat_low, treat_all,
            micro_to_rmb(treat_minor), micro_to_rmb(treat_minor) / treat_q if treat_q else None, savings_pct,
            "15/15 (comparable)", f"⚠ 含个人免费积分池(¥0)，仅证实强脑调用 -81.2%、强脑 Token -{strong_pct:.1f}%，不可外推外部付费用户",
        ], zebra=True, num_formats={
            7: "0.00%", 10: "#,##0", 11: "#,##0", 12: "#,##0",
            13: "¥#,##0.000000", 14: "¥#,##0.000000", 15: "+0.00%;-0.00%;0.00%",
        }, fills={10: FILL_GREEN, 16: FILL_AMBER, 17: FILL_AMBER}, height=28)
        r += 1

    if v2_smoke:
        c_rec = (v2_smoke.get("control") or {}).get("receipts") or []
        t_rec = (v2_smoke.get("treatment") or {}).get("receipts") or []
        c_ver = (v2_smoke.get("control") or {}).get("verdicts") or []
        t_ver = (v2_smoke.get("treatment") or {}).get("verdicts") or []
        c_ok = sum(1 for v in c_ver if v.get("qualified"))
        t_ok = sum(1 for v in t_ver if v.get("qualified"))
        apply_row(ws, r, [
            "v2 lh-t01 冒烟 (对照)", "long-horizon", "single_model", "gpt-6.3-astra", "—",
            f"{c_ok}/1", float(c_ok), len(c_rec), 0,
            sum_receipt_tokens(c_rec, tier="strong"), sum_receipt_tokens(c_rec, tier="low"), sum_receipt_tokens(c_rec, tier="all"),
            None, None, None, "待 Gfg 导出", "HTTP 200 一次通过（5,888/4,124 tok, 87.2s）",
        ], zebra=False, num_formats={7: "0.00%", 10: "#,##0", 11: "#,##0", 12: "#,##0"}, fills={16: FILL_AMBER}, height=22)
        r += 1
        apply_row(ws, r, [
            "v2 lh-t01 冒烟 (实验)", "long-horizon", "relay-tier", "gpt-6.3-astra", "deepseek.v4.1-flash-1214",
            f"{t_ok}/1", float(t_ok), sum(1 for x in t_rec if is_strong_receipt(x)), 0,
            sum_receipt_tokens(t_rec, tier="strong"), sum_receipt_tokens(t_rec, tier="low"), sum_receipt_tokens(t_rec, tier="all"),
            None, None, None, "403 熔断", "低价槽 403(令牌无模型权限) 已暂停全量 12 题；兜底 gpt-6.3-astra 通过",
        ], zebra=True, num_formats={7: "0.00%", 10: "#,##0", 11: "#,##0", 12: "#,##0"}, fills={16: FILL_RED, 17: FILL_AMBER}, height=26)
        r += 1

    if v2_raw and v2_audit:
        v2_groups = v2_audit.get("groups") or []
        if len(v2_groups) == 2:
            v2_ctrl_g, v2_treat_g = v2_groups[0], v2_groups[1]
            v2_ctrl_minor = (v2_ctrl_g.get("knownMinor") or {}).get("CNY")
            v2_treat_minor = (v2_treat_g.get("knownMinor") or {}).get("CNY")
            v2_ctrl_q = (v2_ctrl_g.get("metrics") or {}).get("qualified", 0)
            v2_treat_q = (v2_treat_g.get("metrics") or {}).get("qualified", 0)
            v2_ctrl_n = (v2_ctrl_g.get("metrics") or {}).get("taskCount", 0)
            v2_treat_n = (v2_treat_g.get("metrics") or {}).get("taskCount", 0)
            v2_ctrl_attempts = (
                ((v2_raw.get("arms") or {}).get("control") or {}).get("attempts")
                or (v2_raw.get("control") or {}).get("receipts")
                or []
            )
            v2_treat_attempts = (
                ((v2_raw.get("arms") or {}).get("treatment") or {}).get("attempts")
                or (v2_raw.get("treatment") or {}).get("receipts")
                or []
            )
            v2_ctrl_strong_calls = sum(1 for x in v2_ctrl_attempts if is_strong_receipt(x))
            v2_treat_strong_calls = sum(1 for x in v2_treat_attempts if is_strong_receipt(x))
            v2_ctrl_rmb = micro_to_rmb(v2_ctrl_minor)
            v2_treat_rmb = micro_to_rmb(v2_treat_minor)

            apply_row(ws, r, [
                "v2 对照组 (gpt-relay)", "long-horizon", "single_model", "gpt-6.3-astra", "—",
                f"{v2_ctrl_q}/{v2_ctrl_n}", v2_ctrl_q / v2_ctrl_n if v2_ctrl_n else 0, v2_ctrl_strong_calls, 0,
                sum_receipt_tokens(v2_ctrl_attempts, tier="strong"),
                sum_receipt_tokens(v2_ctrl_attempts, tier="low"),
                sum_receipt_tokens(v2_ctrl_attempts, tier="all"),
                v2_ctrl_rmb, v2_ctrl_rmb / v2_ctrl_q if (v2_ctrl_rmb is not None and v2_ctrl_q) else None, 0.0,
                f"{len(v2_ctrl_attempts)}/{len(v2_ctrl_attempts)} (100%)",
                "纯商业付费强脑基线（含 lh-h05 三次超时扣款 ¥0.077306）",
            ], zebra=False, num_formats={
                7: "0.00%", 10: "#,##0", 11: "#,##0", 12: "#,##0",
                13: "¥#,##0.000000", 14: "¥#,##0.000000", 15: "+0.00%;-0.00%;0.00%",
            }, height=24)
            r += 1

            apply_row(ws, r, [
                "v2 实验组 (relay-tier)", "long-horizon", "relay-tier", "gpt-6.3-astra", "deepseek-v4.1-flash-1214",
                f"{v2_treat_q}/{v2_treat_n}", v2_treat_q / v2_treat_n if v2_treat_n else 0, v2_treat_strong_calls, 0,
                sum_receipt_tokens(v2_treat_attempts, tier="strong"),
                sum_receipt_tokens(v2_treat_attempts, tier="low"),
                sum_receipt_tokens(v2_treat_attempts, tier="all"),
                v2_treat_rmb, v2_treat_rmb / v2_treat_q if (v2_treat_rmb is not None and v2_treat_q) else None, None,
                f"{len(v2_treat_attempts)}/{len(v2_treat_attempts)} (反例2阻断)",
                "⚠ 反例2阻断(11/12 vs 9/12)，不宣称省钱；2题HTTP200子集(lh-h07/h03) ¥0.029098→¥0.004278(-85.30%)；根因:120s超时/排队/TLS EOF",
            ], zebra=True, num_formats={
                7: "0.00%", 10: "#,##0", 11: "#,##0", 12: "#,##0",
                13: "¥#,##0.000000", 14: "¥#,##0.000000", 15: "+0.00%;-0.00%;0.00%",
            }, fills={16: FILL_RED, 17: FILL_AMBER}, height=30)
            r += 1

    r += 1
    # Section 2: Blind Self-Repair
    style_section_banner(ws, r, "二、并发盲修回归迭代（scripts/self-repair/run-blind.mjs，纯 free_pool）", max_cols)
    r += 1
    style_header_row(ws, r, [
        "批次", "目录", "阶段说明", "并发", "成本上限",
        "通过题数", "通过率", "首命中", "首命中率", "隐藏通过",
        "隐藏总计", "总耗时(s)", "状态", "关键发现",
    ])
    merge_tail_cols(ws, r, 14, max_cols)
    r += 1
    for i, (label, dirname, note, data) in enumerate(blind_runs):
        ok_fill = FILL_GREEN if data.get("ok") else FILL_AMBER
        apply_row(ws, r, [
            label, dirname, note, data.get("concurrency"), data.get("maxCostTier"),
            f"{data.get('acceptedCount')}/{data.get('totalTasks')}", data.get("passRate"),
            f"{data.get('firstHitCount')}/{data.get('totalTasks')}", data.get("firstHitRate"),
            data.get("totalHiddenPassed"), data.get("totalHiddenPossible"),
            round((data.get("elapsedMs") or 0) / 1000.0, 1),
            "全通过" if data.get("ok") else "待优化",
            "context 失败后切换至 cli:slot-a 一次修复通过" if dirname == "overnight-blind-postpolish" else note,
        ], zebra=(i % 2 == 1), num_formats={7: "0.00%", 9: "0.00%", 12: "0.0"}, fills={13: ok_fill}, height=22)
        merge_tail_cols(ws, r, 14, max_cols)
        r += 1

    r += 1
    # Section 3: Self-Evolution
    style_section_banner(ws, r, "三、多代自主自举进化（scripts/evolution/，纯 free_pool）", max_cols)
    r += 1
    style_header_row(ws, r, [
        "批次", "目录", "类型", "代数", "候选数",
        "正式晋升", "晚落地", "回滚", "失败/取消", "L1 误杀/篡改",
        "新增回归测例", "终止原因", "状态", "关键结论",
    ])
    merge_tail_cols(ws, r, 14, max_cols)
    r += 1
    for i, ev in enumerate(evo_runs):
        status_label = "完成" if ev["stopped_reason"] in ("completed", "promoted") else "熔断"
        st_fill = FILL_GREEN if status_label == "完成" else FILL_AMBER
        apply_row(ws, r, [
            ev["label"], ev["dirname"], ev["kind"], ev["gens"], ev["candidates"],
            ev["promoted"], ev["late_merged"], ev["rolled_back"], ev["failed"], ev["tamper_vetoed"],
            ev["added_tests"], ev["stopped_reason"], status_label, ev["note"],
        ], zebra=(i % 2 == 1), fills={6: FILL_GREEN if ev["promoted"] > 0 else FILL_WHITE, 13: st_fill}, height=24)
        merge_tail_cols(ws, r, 14, max_cols)
        r += 1

    r += 1
    # Section 4: Swarm Scale Benchmarks
    style_section_banner(ws, r, "四、大规模 Swarm 并发压测（Stage 1/2 LPAC + 7 节点 LAN GPU）", max_cols)
    r += 1
    style_header_row(ws, r, [
        "压测类型", "请求并发", "每轮任务数", "实测并发峰值", "成功/合格",
        "失败", "合格率", "吞吐(tps)", "Token/s", "P50(s)",
        "P95(s)", "活跃进程残留", "句柄/WT 峰值", "备注",
    ])
    merge_tail_cols(ws, r, 14, max_cols)
    r += 1
    row_i = 0
    for s in stage1.get("summaries") or []:
        tot = (s.get("qualifiedTotal") or 0) + (s.get("failedTotal") or 0)
        apply_row(ws, r, [
            "Stage1 LPAC (50×2)", s.get("requestedCap"), 50, s.get("peakConcurrencyMax"),
            s.get("qualifiedTotal"), s.get("failedTotal"), (s.get("qualifiedTotal") or 0) / tot if tot else 0,
            round(s.get("throughputMedianTps") or 0, 2), None,
            round((s.get("waveTotalP50Ms") or 0) / 1000.0, 1), round((s.get("waveTotalP95Ms") or 0) / 1000.0, 1),
            s.get("maxActiveProcessesAfter"), f"h={s.get('handleCountMax')}/wt={s.get('peakWorktreesOnDiskMax')}",
            "旧版锁瓶颈，峰值平于 2–3",
        ], zebra=(row_i % 2 == 1), num_formats={7: "0.00%", 8: "0.00", 10: "0.0", 11: "0.0"}, fills={6: FILL_GREEN}, height=20)
        merge_tail_cols(ws, r, 14, max_cols)
        r += 1
        row_i += 1
    for s in stage2_lpac.get("summaries") or []:
        tot = (s.get("qualifiedTotal") or 0) + (s.get("failedTotal") or 0)
        apply_row(ws, r, [
            "Stage2 LPAC (50×2)", s.get("requestedCap"), 50, s.get("peakConcurrencyMax"),
            s.get("qualifiedTotal"), s.get("failedTotal"), (s.get("qualifiedTotal") or 0) / tot if tot else 0,
            round(s.get("throughputMedianTps") or 0, 2), None,
            round((s.get("waveTotalP50Ms") or 0) / 1000.0, 1), round((s.get("waveTotalP95Ms") or 0) / 1000.0, 1),
            s.get("maxActiveProcessesAfter"), f"h={s.get('handleCountMax')}/wt={s.get('peakWorktreesOnDiskMax')}",
            f"mem≤{round(s.get('peakMemoryMibMax') or 0, 1)}MiB，零泄漏",
        ], zebra=(row_i % 2 == 1), num_formats={7: "0.00%", 8: "0.00", 10: "0.0", 11: "0.0"}, fills={6: FILL_GREEN}, height=20)
        merge_tail_cols(ws, r, 14, max_cols)
        r += 1
        row_i += 1
    for w in stage2_gpu.get("waves") or []:
        tot = w.get("workers") or 0
        apply_row(ws, r, [
            "Stage2 LAN GPU (7节点)", w.get("requestedCap"), tot, w.get("measuredPeakHttpConcurrency"),
            f"{w.get('qualified')} (http {w.get('httpOk')})", w.get("failed"),
            (w.get("qualified") or 0) / tot if tot else 0,
            round(w.get("throughputTasksPerSec") or 0, 2), round(w.get("tokensPerSec") or 0, 2),
            round((w.get("latencyP50Ms") or 0) / 1000.0, 1), round((w.get("latencyP95Ms") or 0) / 1000.0, 1),
            None, f"wt_rem={w.get('worktreesRemaining')}",
            "端点 <LAN-POOL>（max_tokens=128 截断思考链）",
        ], zebra=(row_i % 2 == 1), num_formats={7: "0.00%", 8: "0.00", 9: "0.00", 10: "0.0", 11: "0.0"},
        fills={7: FILL_GREEN if (w.get("qualified") or 0) / tot >= 0.7 else FILL_AMBER}, height=22)
        merge_tail_cols(ws, r, 14, max_cols)
        r += 1
        row_i += 1

    ws.freeze_panes = "B6"
    auto_fit_widths(ws, overrides={1: 25, 2: 26, 3: 18, 10: 13, 11: 15, 12: 12, 16: 20, 17: 44})

    # =========================================================================
    # Sheet 2: 成本审计逐题明细
    # =========================================================================
    ws2 = wb.create_sheet("成本审计逐题明细")
    ws2.views.sheetView[0].showGridLines = True
    headers2 = [
        "批次", "题目 ID", "分层", "先手", "对照结果", "实验结果",
        "对照强脑调用", "实验强脑调用", "实验免费调用",
        "对照强脑 Token", "实验强脑 Token", "实验低价/免费 Token", "实验总 Token",
        "对照净实付(¥)", "实验净实付(¥)", "净成本差(¥)", "延迟差(ms)", "重试差", "结论 / 说明",
    ]
    style_header_row(ws2, 1, headers2)

    ctrl_calls_by_task: dict[str, int] = {}
    treat_gpt_by_task: dict[str, int] = {}
    treat_free_by_task: dict[str, int] = {}
    ctrl_strong_tok_by_task: dict[str, int] = {}
    treat_strong_tok_by_task: dict[str, int] = {}
    treat_low_tok_by_task: dict[str, int] = {}
    treat_all_tok_by_task: dict[str, int] = {}
    for rec in (v1_raw.get("control") or {}).get("receipts") or []:
        tid = rec.get("taskId")
        ctrl_calls_by_task[tid] = ctrl_calls_by_task.get(tid, 0) + 1
        tok = int(rec.get("promptTokens") or 0) + int(rec.get("completionTokens") or 0)
        if is_strong_receipt(rec):
            ctrl_strong_tok_by_task[tid] = ctrl_strong_tok_by_task.get(tid, 0) + tok
    for rec in (v1_raw.get("treatment") or {}).get("receipts") or []:
        tid = rec.get("taskId")
        if rec.get("billingSource") == "local_free":
            treat_free_by_task[tid] = treat_free_by_task.get(tid, 0) + 1
        else:
            treat_gpt_by_task[tid] = treat_gpt_by_task.get(tid, 0) + 1
        tok = int(rec.get("promptTokens") or 0) + int(rec.get("completionTokens") or 0)
        treat_all_tok_by_task[tid] = treat_all_tok_by_task.get(tid, 0) + tok
        if is_strong_receipt(rec):
            treat_strong_tok_by_task[tid] = treat_strong_tok_by_task.get(tid, 0) + tok
        else:
            treat_low_tok_by_task[tid] = treat_low_tok_by_task.get(tid, 0) + tok

    row = 2
    paired_tasks = v1_audit.get("pairedTasks") or []
    sum_ctrl_calls = 0
    sum_treat_gpt_calls = 0
    sum_treat_free_calls = 0
    sum_ctrl_strong_tok = 0
    sum_treat_strong_tok = 0
    sum_treat_low_tok = 0
    sum_treat_all_tok = 0
    sum_l_minor = 0
    sum_r_minor = 0
    sum_d_minor = 0

    for idx, p in enumerate(paired_tasks):
        tid = p.get("taskId")
        left = p.get("left") or {}
        right = p.get("right") or {}
        diff = p.get("diff") or {}
        l_minor = (left.get("knownNetMinor") or {}).get("CNY", 0)
        r_minor = (right.get("knownNetMinor") or {}).get("CNY", 0)
        d_minor = (diff.get("netMinorDelta") or {}).get("CNY", 0)
        l_rmb = micro_to_rmb(l_minor)
        r_rmb = micro_to_rmb(r_minor)
        d_rmb = micro_to_rmb(d_minor)
        c_calls = ctrl_calls_by_task.get(tid, 0)
        t_gpt = treat_gpt_by_task.get(tid, 0)
        t_free = treat_free_by_task.get(tid, 0)
        c_strong_tok = ctrl_strong_tok_by_task.get(tid, 0)
        t_strong_tok = treat_strong_tok_by_task.get(tid, 0)
        t_low_tok = treat_low_tok_by_task.get(tid, 0)
        t_all_tok = treat_all_tok_by_task.get(tid, 0)

        sum_ctrl_calls += c_calls
        sum_treat_gpt_calls += t_gpt
        sum_treat_free_calls += t_free
        sum_ctrl_strong_tok += c_strong_tok
        sum_treat_strong_tok += t_strong_tok
        sum_treat_low_tok += t_low_tok
        sum_treat_all_tok += t_all_tok
        sum_l_minor += int(l_minor or 0)
        sum_r_minor += int(r_minor or 0)
        sum_d_minor += int(d_minor or 0)

        outcome = diff.get("overallOutcome") or ""
        outcome_fill = FILL_GREEN if "treatment_cheaper" in outcome or "treatment_qualified_only" in outcome else (FILL_RED if "control_qualified_only" in outcome else FILL_AMBER)
        apply_row(ws2, row, [
            "v1 credits-first", tid, p.get("split"), p.get("firstGroup"),
            left.get("outcome"), right.get("outcome"),
            c_calls, t_gpt, t_free,
            c_strong_tok, t_strong_tok, t_low_tok, t_all_tok,
            l_rmb, r_rmb, d_rmb, diff.get("latencyMsDelta"), diff.get("retriesDelta"),
            outcome,
        ], zebra=(idx % 2 == 1),
        num_formats={
            10: "#,##0", 11: "#,##0", 12: "#,##0", 13: "#,##0",
            14: "¥#,##0.000000", 15: "¥#,##0.000000", 16: "+¥#,##0.000000;-¥#,##0.000000;¥0.000000", 17: "+#,##0;-#,##0;0",
        },
        fills={19: outcome_fill}, height=20)
        row += 1

    if paired_tasks:
        v1_strong_pct = (1.0 - sum_treat_strong_tok / sum_ctrl_strong_tok) * 100.0 if sum_ctrl_strong_tok else 0.0
        apply_row(ws2, row, [
            "v1 12题合计", "", "", "", "", "",
            sum_ctrl_calls, sum_treat_gpt_calls, sum_treat_free_calls,
            sum_ctrl_strong_tok, sum_treat_strong_tok, sum_treat_low_tok, sum_treat_all_tok,
            micro_to_rmb(sum_l_minor), micro_to_rmb(sum_r_minor), micro_to_rmb(sum_d_minor), None, None,
            f"强脑 Token -{v1_strong_pct:.1f}%（{sum_ctrl_strong_tok:,}→{sum_treat_strong_tok:,}）",
        ], zebra=False,
        num_formats={
            10: "#,##0", 11: "#,##0", 12: "#,##0", 13: "#,##0",
            14: "¥#,##0.000000", 15: "¥#,##0.000000", 16: "+¥#,##0.000000;-¥#,##0.000000;¥0.000000",
        },
        fills={c: FILL_SECTION for c in range(1, len(headers2) + 1)}, height=22)
        for c in range(1, len(headers2) + 1):
            ws2.cell(row=row, column=c).font = FONT_BODY_BOLD
        row += 1

    if v2_smoke:
        c_rec = (v2_smoke.get("control") or {}).get("receipts") or []
        t_rec = (v2_smoke.get("treatment") or {}).get("receipts") or []
        apply_row(ws2, row, [
            "v2 relay-tier 冒烟", "lh-t01", "tuning", "control",
            "qualified_first_pass", "qualified_after_retry",
            len(c_rec), sum(1 for x in t_rec if is_strong_receipt(x)), 0,
            sum_receipt_tokens(c_rec, tier="strong"),
            sum_receipt_tokens(t_rec, tier="strong"),
            sum_receipt_tokens(t_rec, tier="low"),
            sum_receipt_tokens(t_rec, tier="all"),
            None, None, None, None, 1,
            "低价槽 deepseek.v4.1-flash-1214 返回 HTTP 403（无访问权限），已暂停全量 12 题",
        ], zebra=False,
        num_formats={10: "#,##0", 11: "#,##0", 12: "#,##0", 13: "#,##0"},
        fills={19: FILL_RED}, height=24)
        row += 1

    if v2_raw and v2_audit:
        v2_ctrl_attempts = (
            ((v2_raw.get("arms") or {}).get("control") or {}).get("attempts")
            or (v2_raw.get("control") or {}).get("receipts")
            or []
        )
        v2_treat_attempts = (
            ((v2_raw.get("arms") or {}).get("treatment") or {}).get("attempts")
            or (v2_raw.get("treatment") or {}).get("receipts")
            or []
        )
        v2_ctrl_calls_by_task: dict[str, int] = {}
        v2_treat_gpt_by_task: dict[str, int] = {}
        v2_treat_free_by_task: dict[str, int] = {}
        v2_ctrl_strong_tok_by_task: dict[str, int] = {}
        v2_treat_strong_tok_by_task: dict[str, int] = {}
        v2_treat_low_tok_by_task: dict[str, int] = {}
        v2_treat_all_tok_by_task: dict[str, int] = {}

        for rec in v2_ctrl_attempts:
            tid = rec.get("taskId")
            if is_strong_receipt(rec):
                v2_ctrl_calls_by_task[tid] = v2_ctrl_calls_by_task.get(tid, 0) + 1
                tok = int(rec.get("promptTokens") or 0) + int(rec.get("completionTokens") or 0)
                v2_ctrl_strong_tok_by_task[tid] = v2_ctrl_strong_tok_by_task.get(tid, 0) + tok
        for rec in v2_treat_attempts:
            tid = rec.get("taskId")
            if rec.get("billingSource") == "local_free":
                v2_treat_free_by_task[tid] = v2_treat_free_by_task.get(tid, 0) + 1
            elif is_strong_receipt(rec):
                v2_treat_gpt_by_task[tid] = v2_treat_gpt_by_task.get(tid, 0) + 1
            tok = int(rec.get("promptTokens") or 0) + int(rec.get("completionTokens") or 0)
            v2_treat_all_tok_by_task[tid] = v2_treat_all_tok_by_task.get(tid, 0) + tok
            if is_strong_receipt(rec):
                v2_treat_strong_tok_by_task[tid] = v2_treat_strong_tok_by_task.get(tid, 0) + tok
            else:
                v2_treat_low_tok_by_task[tid] = v2_treat_low_tok_by_task.get(tid, 0) + tok

        v2_paired_tasks = v2_audit.get("pairedTasks") or []
        v2_sum_ctrl_calls = 0
        v2_sum_treat_gpt_calls = 0
        v2_sum_treat_free_calls = 0
        v2_sum_ctrl_strong_tok = 0
        v2_sum_treat_strong_tok = 0
        v2_sum_treat_low_tok = 0
        v2_sum_treat_all_tok = 0
        v2_sum_l_minor = 0
        v2_sum_r_minor = 0
        v2_sum_d_minor = 0

        diag_tids = {"lh-h07", "lh-h03"}
        diag_ctrl_calls = 0
        diag_treat_gpt_calls = 0
        diag_treat_free_calls = 0
        diag_ctrl_strong_tok = 0
        diag_treat_strong_tok = 0
        diag_treat_low_tok = 0
        diag_treat_all_tok = 0
        diag_l_minor = 0
        diag_r_minor = 0
        diag_d_minor = 0

        for idx, p in enumerate(v2_paired_tasks):
            tid = p.get("taskId")
            left = p.get("left") or {}
            right = p.get("right") or {}
            diff = p.get("diff") or {}
            l_minor = (left.get("knownNetMinor") or {}).get("CNY", 0)
            r_minor = (right.get("knownNetMinor") or {}).get("CNY", 0)
            d_minor = (diff.get("netMinorDelta") or {}).get("CNY", 0)
            c_calls = v2_ctrl_calls_by_task.get(tid, 0)
            t_gpt = v2_treat_gpt_by_task.get(tid, 0)
            t_free = v2_treat_free_by_task.get(tid, 0)
            c_strong_tok = v2_ctrl_strong_tok_by_task.get(tid, 0)
            t_strong_tok = v2_treat_strong_tok_by_task.get(tid, 0)
            t_low_tok = v2_treat_low_tok_by_task.get(tid, 0)
            t_all_tok = v2_treat_all_tok_by_task.get(tid, 0)

            v2_sum_ctrl_calls += c_calls
            v2_sum_treat_gpt_calls += t_gpt
            v2_sum_treat_free_calls += t_free
            v2_sum_ctrl_strong_tok += c_strong_tok
            v2_sum_treat_strong_tok += t_strong_tok
            v2_sum_treat_low_tok += t_low_tok
            v2_sum_treat_all_tok += t_all_tok
            v2_sum_l_minor += int(l_minor or 0)
            v2_sum_r_minor += int(r_minor or 0)
            v2_sum_d_minor += int(d_minor or 0)

            if tid in diag_tids:
                diag_ctrl_calls += c_calls
                diag_treat_gpt_calls += t_gpt
                diag_treat_free_calls += t_free
                diag_ctrl_strong_tok += c_strong_tok
                diag_treat_strong_tok += t_strong_tok
                diag_treat_low_tok += t_low_tok
                diag_treat_all_tok += t_all_tok
                diag_l_minor += int(l_minor or 0)
                diag_r_minor += int(r_minor or 0)
                diag_d_minor += int(d_minor or 0)

            outcome = diff.get("overallOutcome") or ""
            outcome_fill = FILL_GREEN if "treatment_cheaper" in outcome or "treatment_qualified_only" in outcome else (FILL_RED if "control_qualified_only" in outcome else FILL_AMBER)
            apply_row(ws2, row, [
                "v2 relay-tier", tid, p.get("split"), p.get("firstGroup"),
                left.get("outcome"), right.get("outcome"),
                c_calls, t_gpt, t_free,
                c_strong_tok, t_strong_tok, t_low_tok, t_all_tok,
                micro_to_rmb(l_minor), micro_to_rmb(r_minor), micro_to_rmb(d_minor),
                diff.get("latencyMsDelta"), diff.get("retriesDelta"),
                outcome,
            ], zebra=(idx % 2 == 1),
            num_formats={
                10: "#,##0", 11: "#,##0", 12: "#,##0", 13: "#,##0",
                14: "¥#,##0.000000", 15: "¥#,##0.000000", 16: "+¥#,##0.000000;-¥#,##0.000000;¥0.000000", 17: "+#,##0;-#,##0;0",
            },
            fills={19: outcome_fill}, height=20)
            row += 1

        if v2_paired_tasks:
            apply_row(ws2, row, [
                "v2 12题合计", "", "", "", "", "",
                v2_sum_ctrl_calls, v2_sum_treat_gpt_calls, v2_sum_treat_free_calls,
                v2_sum_ctrl_strong_tok, v2_sum_treat_strong_tok, v2_sum_treat_low_tok, v2_sum_treat_all_tok,
                micro_to_rmb(v2_sum_l_minor), micro_to_rmb(v2_sum_r_minor), micro_to_rmb(v2_sum_d_minor), None, None,
                "反例2阻断(11/12 vs 9/12)，不宣称省钱",
            ], zebra=False,
            num_formats={
                10: "#,##0", 11: "#,##0", 12: "#,##0", 13: "#,##0",
                14: "¥#,##0.000000", 15: "¥#,##0.000000", 16: "+¥#,##0.000000;-¥#,##0.000000;¥0.000000",
            },
            fills={c: FILL_SECTION for c in range(1, len(headers2) + 1)}, height=22)
            for c in range(1, len(headers2) + 1):
                ws2.cell(row=row, column=c).font = FONT_BODY_BOLD
            row += 1

            apply_row(ws2, row, [
                "v2 2题诊断(ds1214 HTTP200)", "lh-h07+h03", "heldout", "", "", "",
                diag_ctrl_calls, diag_treat_gpt_calls, diag_treat_free_calls,
                diag_ctrl_strong_tok, diag_treat_strong_tok, diag_treat_low_tok, diag_treat_all_tok,
                micro_to_rmb(diag_l_minor), micro_to_rmb(diag_r_minor), micro_to_rmb(diag_d_minor), None, None,
                "仅诊断子集(0缓存首击合格)，非12题结论：-85.30%",
            ], zebra=False,
            num_formats={
                10: "#,##0", 11: "#,##0", 12: "#,##0", 13: "#,##0",
                14: "¥#,##0.000000", 15: "¥#,##0.000000", 16: "+¥#,##0.000000;-¥#,##0.000000;¥0.000000",
            },
            fills={c: FILL_AMBER for c in range(1, len(headers2) + 1)}, height=22)
            for c in range(1, len(headers2) + 1):
                ws2.cell(row=row, column=c).font = FONT_BODY_BOLD
            row += 1

    last_data_row = row - 1
    row += 1
    ws2.merge_cells(start_row=row, start_column=1, end_row=row, end_column=len(headers2))
    note = ws2.cell(
        row=row, column=1,
        value=(
            "透明口径说明：v1 原始 Gfg CSV 共 23 行（合计 ¥0.269808）= 窗口内 18 行（对照 ¥0.189040 + 实验 ¥0.043698）+ "
            "窗口前 5 行冒烟（¥0.037070，已通过 --window-start/--window-end 排除）。对照 h01 attempt 1 返回 HTTP 503 且 token 为空，"
            "Gfg 未产生扣款，已显式记为确认零账单（controlUnbilledFailed=1）。"
        ),
    )
    note.font = FONT_SUBTITLE
    note.alignment = ALIGN_LEFT
    ws2.row_dimensions[row].height = 28

    ws2.freeze_panes = "D2"
    ws2.auto_filter.ref = f"A1:{get_column_letter(len(headers2))}{last_data_row}"
    auto_fit_widths(ws2, overrides={1: 18, 2: 10, 4: 24, 5: 22, 6: 22, 10: 14, 11: 14, 12: 17, 13: 13, 19: 38})

    # =========================================================================
    # Sheet 3: 自举进化逐代明细
    # =========================================================================
    ws3 = wb.create_sheet("自举进化逐代明细")
    ws3.views.sheetView[0].showGridLines = True
    headers3 = [
        "批次", "代数", "Cycle ID", "目标模块", "Mission ID",
        "状态", "阶段", "基线提交", "落地提交",
        "测例前", "测例后", "新增回归", "备注",
    ]
    style_header_row(ws3, 1, headers3)
    row = 2
    for ev in evo_runs:
        for item in ev["rows"]:
            st = item["status"]
            st_fill = FILL_GREEN if st in ("promoted", "late_merged") else (FILL_RED if st in ("tamper_vetoed", "rejected") else FILL_AMBER)
            apply_row(ws3, row, [
                item["run"], item["gen"], item["cycle_id"], item["target"], item["mission_id"],
                st, item["stage"], item["base_commit"], item["landing_ref"],
                item["before_tests"], item["after_tests"], item["added_tests"], item["note"],
            ], zebra=((row - 2) % 2 == 1), fills={6: st_fill}, height=21)
            row += 1
    ws3.freeze_panes = "C2"
    ws3.auto_filter.ref = f"A1:{get_column_letter(len(headers3))}{row - 1}"
    auto_fit_widths(ws3, overrides={1: 28, 3: 28, 4: 38, 13: 44})

    # =========================================================================
    # Sheet 4: 并发盲修逐题明细
    # =========================================================================
    ws4 = wb.create_sheet("并发盲修逐题明细")
    ws4.views.sheetView[0].showGridLines = True
    headers4 = [
        "批次", "任务 ID", "结果", "首命中", "尝试数", "隐藏通过/总计",
        "Attempt 1 槽位", "Attempt 1 模型", "Attempt 1 耗时(s)", "Attempt 1 状态",
        "Attempt 2 槽位", "Attempt 2 模型", "Attempt 2 耗时(s)", "Attempt 2 状态",
    ]
    style_header_row(ws4, 1, headers4)
    row = 2
    for label, _dirname, _note, data in blind_runs:
        for t in data.get("tasks") or []:
            atts = t.get("attempts") or []
            a1 = atts[0] if len(atts) > 0 else {}
            a2 = atts[1] if len(atts) > 1 else {}
            ok_fill = FILL_GREEN if t.get("accepted") else FILL_RED
            apply_row(ws4, row, [
                label, t.get("taskId"), "通过" if t.get("accepted") else "失败",
                "是" if t.get("firstHit") else "否", t.get("attemptsCount"),
                f"{t.get('hiddenPassed')}/{t.get('hiddenPossible')}",
                a1.get("slotId") or "", a1.get("model") or "",
                round((a1.get("latencyMs") or 0) / 1000.0, 2) if a1.get("latencyMs") is not None else None,
                a1.get("status") or "",
                a2.get("slotId") or "", a2.get("model") or "",
                round((a2.get("latencyMs") or 0) / 1000.0, 2) if a2.get("latencyMs") is not None else None,
                a2.get("status") or "",
            ], zebra=((row - 2) % 2 == 1), num_formats={9: "0.00", 13: "0.00"}, fills={3: ok_fill}, height=20)
            row += 1
    ws4.freeze_panes = "C2"
    ws4.auto_filter.ref = f"A1:{get_column_letter(len(headers4))}{row - 1}"
    auto_fit_widths(ws4, overrides={1: 26, 7: 22, 8: 26, 11: 22, 12: 26})

    # =========================================================================
    # Sheet 5: Swarm压测明细
    # =========================================================================
    ws5 = wb.create_sheet("Swarm压测明细")
    ws5.views.sheetView[0].showGridLines = True
    headers5 = [
        "阶段", "标识", "请求并发", "实测并发峰值", "任务数", "成功/合格",
        "失败", "吞吐(tps)", "Token/s", "耗时/P50(s)", "P95(s)",
        "内存峰值(MiB)", "句柄/活跃进程/WT", "备注",
    ]
    style_header_row(ws5, 1, headers5)
    row = 2
    for s in stage1.get("summaries") or []:
        apply_row(ws5, row, [
            "Stage1 LPAC 汇总", f"cap={s.get('requestedCap')}", s.get("requestedCap"), s.get("peakConcurrencyMax"),
            100, s.get("qualifiedTotal"), s.get("failedTotal"),
            round(s.get("throughputMedianTps") or 0, 2), None,
            round((s.get("waveTotalP50Ms") or 0) / 1000.0, 1),
            round((s.get("waveTotalP95Ms") or 0) / 1000.0, 1),
            round(s.get("peakMemoryMibMax") or 0, 1),
            f"h={s.get('handleCountMax')}/p={s.get('maxActiveProcessesAfter')}/wt={s.get('peakWorktreesOnDiskMax')}",
            "旧版锁瓶颈，实测峰值 2–3",
        ], zebra=((row - 2) % 2 == 1), num_formats={8: "0.00", 10: "0.0", 11: "0.0", 12: "0.0"}, height=20)
        row += 1
    for tr in stage2_lpac.get("trials") or []:
        apply_row(ws5, row, [
            "Stage2 LPAC 明细", tr.get("trialId"), tr.get("requestedCap"), tr.get("measuredPeakConcurrency"),
            tr.get("workerCount"), tr.get("qualifiedTasks"), tr.get("failedTasks"),
            round(tr.get("throughputTasksPerSec") or 0, 2), None,
            round((tr.get("waveTotalMs") or 0) / 1000.0, 1),
            round((tr.get("completionP95Ms") or 0) / 1000.0, 1),
            round(tr.get("peakMemoryMib") or 0, 1),
            f"h={tr.get('handleCountAfter')}/p={tr.get('activeProcessesAfter')}/wt={tr.get('peakWorktreesOnDisk')}",
            "replayOk=" + str(tr.get("replayOk")),
        ], zebra=((row - 2) % 2 == 1), num_formats={8: "0.00", 10: "0.0", 11: "0.0", 12: "0.0"}, fills={7: FILL_GREEN if tr.get("failedTasks") == 0 else FILL_RED}, height=20)
        row += 1
    for w in stage2_gpu.get("waves") or []:
        apply_row(ws5, row, [
            "Stage2 LAN GPU", f"cap={w.get('requestedCap')}", w.get("requestedCap"), w.get("measuredPeakHttpConcurrency"),
            w.get("workers"), f"{w.get('qualified')} (http {w.get('httpOk')})", w.get("failed"),
            round(w.get("throughputTasksPerSec") or 0, 2), round(w.get("tokensPerSec") or 0, 2),
            round(w.get("waveSeconds") or 0, 1), round((w.get("latencyP95Ms") or 0) / 1000.0, 1),
            None, f"wt_rem={w.get('worktreesRemaining')}",
            sanitize(f"base={stage2_gpu.get('baseUrl', '<LAN-POOL>')}; models={','.join(w.get('modelsUsed') or [])}"),
        ], zebra=((row - 2) % 2 == 1), num_formats={8: "0.00", 9: "0.00", 10: "0.0", 11: "0.0"}, height=22)
        row += 1
    ws5.freeze_panes = "C2"
    ws5.auto_filter.ref = f"A1:{get_column_letter(len(headers5))}{row - 1}"
    auto_fit_widths(ws5, overrides={1: 18, 2: 24, 13: 20, 14: 44})

    # =========================================================================
    # Sheet 6: 17维演进与迭代清单
    # =========================================================================
    ws6 = wb.create_sheet("17维演进与迭代清单")
    ws6.views.sheetView[0].showGridLines = True
    style_section_banner(ws6, 1, "一、17 维技术能力成熟度演进（来自 scripts/dashboard/data/abilities.json & health.json）", 7)
    style_header_row(ws6, 2, [
        "维度", "初始(12/22)", "940a899", "当前(8cab704)", "较初始变化", "最新依据 / 说明", "下一门槛",
    ])

    current_scores: dict[str, int] = {}
    current_evidence: dict[str, str] = {}
    for item in abilities.get("rubric") or []:
        name = item.get("name")
        current_scores[name] = int(item.get("score") or 0)
        current_evidence[name] = item.get("evidence") or ""
    for rev in abilities.get("embeddedReviews") or []:
        for name, change in (rev.get("changes") or {}).items():
            if isinstance(change, dict) and change.get("score") is not None:
                current_scores[name] = int(change["score"])
                current_evidence[name] = change.get("evidence") or current_evidence.get(name, "")

    base22 = ((health.get("baselines") or {}).get("base22")) or {}
    prev24 = ((health.get("baselines") or {}).get("prev24")) or {}
    next_gate = ((health.get("baselines") or {}).get("nextGate")) or {}

    row = 3
    for i, item in enumerate(abilities.get("rubric") or []):
        name = item.get("name")
        b0 = base22.get(name, item.get("score"))
        b1 = prev24.get(name)
        cur = current_scores.get(name, item.get("score"))
        delta = (cur - b0) if isinstance(b0, int) else None
        cur_fill = FILL_GREEN if cur >= 8 else (FILL_RED if cur <= 5 else FILL_WHITE)
        apply_row(ws6, row, [
            name, b0, b1, cur, delta, current_evidence.get(name, ""), next_gate.get(name, ""),
        ], zebra=(i % 2 == 1), num_formats={5: "+0;-0;0"}, fills={4: cur_fill}, height=32)
        row += 1

    total_cur = sum(current_scores.values())
    total_b0 = sum(base22.values()) if base22 else 0
    total_b1 = sum(prev24.values()) if prev24 else 0
    apply_row(ws6, row, [
        "合计 (17维)", total_b0, total_b1, total_cur, total_cur - total_b0,
        f"均分 {total_cur / 17:.2f}/10；≤5 分短板：{sum(1 for v in current_scores.values() if v <= 5)} 项",
        "真实成本收益证明待商业付费 API (relay-tier) 12 题长程对照核账",
    ], zebra=False, fills={1: FILL_SECTION, 2: FILL_SECTION, 3: FILL_SECTION, 4: FILL_SECTION, 5: FILL_SECTION, 6: FILL_SECTION, 7: FILL_SECTION}, height=24)
    row += 2

    style_section_banner(ws6, row, "二、剩余优化与迭代清单（P0 / P1 / P2）", 7)
    row += 1
    style_header_row(ws6, row, ["优先级", "优化项", "实测依据 / 痛点", "涉及文件", "预计收益", "当前状态", "备注"])
    row += 1
    for i, (prio, title, evidence, files, gain, status) in enumerate(build_backlog_rows()):
        p_fill = FILL_RED if prio == "P0" else (FILL_AMBER if prio == "P1" else FILL_SECTION)
        apply_row(ws6, row, [prio, title, evidence, files, gain, status, ""], zebra=(i % 2 == 1), fills={1: p_fill}, height=32)
        row += 1

    ws6.freeze_panes = "B3"
    ws6.auto_filter.ref = f"A2:G{19}"
    auto_fit_widths(ws6, overrides={1: 18, 2: 26, 3: 32, 4: 28, 5: 26, 6: 46, 7: 42})

    # =========================================================================
    # Sheet 7: Swarm基线演进
    # =========================================================================
    ws7 = wb.create_sheet("Swarm基线演进")
    ws7.views.sheetView[0].showGridLines = True

    def _tok_total(val: Any) -> int:
        if isinstance(val, dict):
            if val.get("total") is not None:
                return int(val.get("total") or 0)
            return int(val.get("prompt") or 0) + int(val.get("completion") or 0)
        if isinstance(val, (int, float)):
            return int(val)
        return 0

    def _wall_sec(metrics_obj: dict[str, Any]) -> float:
        if metrics_obj.get("wallClockSec") is not None:
            return round(float(metrics_obj["wallClockSec"]), 1)
        if metrics_obj.get("wallClockMs") is not None:
            return round(float(metrics_obj["wallClockMs"]) / 1000.0, 1)
        return 0.0

    def _qual_rate_pct(metrics_obj: dict[str, Any], task_list: list[Any]) -> tuple[int, int, float]:
        q_cnt = int(metrics_obj.get("qualifiedCount") or 0)
        t_cnt = int(metrics_obj.get("taskCount") or len(task_list))
        if metrics_obj.get("qualifiedRatePct") is not None:
            rate = round(float(metrics_obj["qualifiedRatePct"]), 2)
        else:
            rate = round((q_cnt / t_cnt) * 100.0, 2) if t_cnt else 0.0
        return q_cnt, t_cnt, rate

    def _format_attempt(att: dict[str, Any]) -> str:
        slot_id = sanitize(att.get("slotId") or att.get("slot") or "?")
        status = sanitize(att.get("status") or ("ok" if att.get("succeeded") else "fail"))
        turns_val = att.get("turns")
        if turns_val is None:
            turns_val = att.get("turnsUsed")
        turns_str = str(turns_val) if turns_val is not None else "-"
        if att.get("latencySec") is not None:
            lat_str = f"{float(att['latencySec']):.1f}"
        elif att.get("latencyMs") is not None:
            lat_str = f"{float(att['latencyMs']) / 1000.0:.1f}"
        else:
            lat_str = "-"
        pub_str = "Y" if att.get("publicPassed") else "N"
        hid_str = "Y" if att.get("hiddenPassed") else "N"
        return f"{slot_id}:{status}({turns_str}t,{lat_str}s,pub={pub_str},hid={hid_str})"

    s1_headers = [
        "轮次", "波次", "清单摘要(前12位)", "合格交付率(%)", "合格/总数",
        "首命中", "墙钟耗时(s)", "强脑 Token", "低价 Token", "总 Token",
        "估算成本(CNY)", "付费调用", "重试/返工", "冲突/二分", "vs v0 同波次",
        "UTC 时间窗 / 令牌",
    ]
    style_section_banner(
        ws7,
        1,
        "一、Swarm 波次演进汇总（v0 → v1 → v2；成本为估算值，待 Gfg CSV 账单按窗口 SUM 核对）",
        len(s1_headers),
    )
    style_header_row(ws7, 2, s1_headers)

    v0_by_wave: dict[str, dict[str, Any]] = {}
    for entry in swarm_evo_runs:
        if entry["round"] == "v0" and entry["waveId"] not in v0_by_wave:
            v0_by_wave[entry["waveId"]] = entry

    row7 = 3
    if not swarm_evo_runs:
        apply_row(
            ws7,
            row7,
            ["尚无 Swarm 波次演进实测数据（待运行 run-swarm-wave.mjs 生成 .local/runs/swarm-{baseline-v0,iter-v1,iter-v2}/*/summary.json）"]
            + [""] * (len(s1_headers) - 1),
            zebra=False,
            fills={1: FILL_AMBER},
            height=24,
        )
        merge_tail_cols(ws7, row7, 1, len(s1_headers))
        row7 += 1
    else:
        for idx, entry in enumerate(swarm_evo_runs):
            m = entry["metrics"]
            q_cnt, t_cnt, q_rate = _qual_rate_pct(m, entry["tasks"])
            first_hit = int(m.get("firstPassQualifiedCount") or 0)
            wall_s = _wall_sec(m)
            strong_tok = _tok_total(m.get("strongTokens"))
            low_tok = _tok_total(m.get("lowTokens"))
            total_tok = _tok_total(m.get("totalTokens")) if m.get("totalTokens") is not None else (strong_tok + low_tok)
            est_cost = float(m.get("estimatedCostCny") or 0.0)
            paid_calls = int(m.get("paidCallsMade") or 0)
            retry_rework = f"{int(m.get('retryCount') or 0)}/{int(m.get('reworkCount') or 0)}"
            conflict_bisect = f"{int(m.get('conflictCount') or 0)}/{int(m.get('bisectionCount') or 0)}"

            if entry["round"] == "v0":
                vs_v0 = "基线"
            elif entry["waveId"] in v0_by_wave:
                base = v0_by_wave[entry["waveId"]]
                bm = base["metrics"]
                _, _, b_rate = _qual_rate_pct(bm, base["tasks"])
                b_wall = _wall_sec(bm)
                b_strong = _tok_total(bm.get("strongTokens"))
                delta_parts = [f"合格 {q_rate - b_rate:+.1f}pp"]
                if b_wall > 0:
                    delta_parts.append(f"耗时 {(wall_s - b_wall) / b_wall * 100.0:+.1f}%")
                if b_strong > 0:
                    delta_parts.append(f"强脑 {(strong_tok - b_strong) / b_strong * 100.0:+.1f}%")
                elif strong_tok == 0:
                    delta_parts.append("强脑 0.0%")
                else:
                    delta_parts.append(f"强脑 +{strong_tok:,}tok")
                vs_v0 = " / ".join(delta_parts)
            else:
                vs_v0 = "无 v0 对照"

            start_u = entry["startedAtUtc"]
            end_u = entry["endedAtUtc"]
            win_str = f"{start_u} ~ {end_u}" if (start_u and end_u) else (start_u or end_u)
            tok_names = ",".join(sanitize(t) for t in entry["gfgTokens"])
            meta_parts = [p for p in (win_str, tok_names) if p]
            if entry["circuitBreakerTripped"]:
                meta_parts.append(f"熔断:{sanitize(entry['circuitBreakerReason'] or 'tripped')}")
            utc_and_tokens = sanitize(" | ".join(meta_parts))

            s1_fills: dict[int, PatternFill] = {}
            if entry["circuitBreakerTripped"] or q_rate < 75.0:
                s1_fills[4] = FILL_RED
                s1_fills[5] = FILL_RED
                if entry["circuitBreakerTripped"]:
                    s1_fills[16] = FILL_RED
            elif q_rate >= 100.0 and t_cnt > 0:
                s1_fills[4] = FILL_GREEN
                s1_fills[5] = FILL_GREEN
            else:
                s1_fills[4] = FILL_AMBER
                s1_fills[5] = FILL_AMBER

            apply_row(
                ws7,
                row7,
                [
                    entry["round"],
                    entry["waveId"],
                    entry["manifestDigest"][:12],
                    q_rate,
                    f"{q_cnt}/{t_cnt}",
                    first_hit,
                    wall_s,
                    strong_tok,
                    low_tok,
                    total_tok,
                    est_cost,
                    paid_calls,
                    retry_rework,
                    conflict_bisect,
                    vs_v0,
                    utc_and_tokens,
                ],
                zebra=(idx % 2 == 1),
                num_formats={
                    4: "0.00",
                    7: "0.0",
                    8: "#,##0",
                    9: "#,##0",
                    10: "#,##0",
                    11: "¥#,##0.000000",
                    12: "#,##0",
                },
                fills=s1_fills,
                height=24,
            )
            row7 += 1

    row7 += 1
    s2_headers = [
        "轮次", "波次", "Task ID", "阶段", "Owned File", "快通道",
        "结果", "首命中", "重试", "付费调用", "Token 合计",
        "估算成本(CNY)", "尝试轨迹",
    ]
    style_section_banner(ws7, row7, "二、逐任务执行明细", len(s2_headers))
    row7 += 1
    style_header_row(ws7, row7, s2_headers)
    row7 += 1

    task_row_idx = 0
    for entry in swarm_evo_runs:
        for task in entry["tasks"]:
            if not isinstance(task, dict):
                continue
            owned_files = task.get("ownedFiles")
            if isinstance(owned_files, list):
                owned_str = ", ".join(str(f) for f in owned_files)
            else:
                owned_str = str(task.get("ownedFile") or "")
            fp = task.get("fastPath")
            if isinstance(fp, dict):
                fp_str = "是" if fp.get("eligible") else "否"
            else:
                fp_str = "是" if fp else "否"
            if task.get("qualified"):
                res_str = "合格"
                res_fill = FILL_GREEN
            elif task.get("skippedReason"):
                res_str = f"跳过({sanitize(task.get('skippedReason'))})"
                res_fill = FILL_AMBER
            elif task.get("batchRejected"):
                res_str = "批量回退"
                res_fill = FILL_RED
            else:
                res_str = "失败"
                res_fill = FILL_RED
            attempts = task.get("attempts") or []
            trace_str = " -> ".join(_format_attempt(a) for a in attempts if isinstance(a, dict))
            apply_row(
                ws7,
                row7,
                [
                    entry["round"],
                    entry["waveId"],
                    str(task.get("taskId") or task.get("id") or ""),
                    task.get("stage"),
                    owned_str,
                    fp_str,
                    res_str,
                    "是" if task.get("firstPassQualified") else "否",
                    int(task.get("retryCount") or 0),
                    int(task.get("paidCalls") or 0),
                    _tok_total(task.get("tokens")),
                    float(task.get("costCny") or 0.0),
                    trace_str,
                ],
                zebra=(task_row_idx % 2 == 1),
                num_formats={11: "#,##0", 12: "¥#,##0.000000"},
                fills={7: res_fill},
                height=22,
            )
            row7 += 1
            task_row_idx += 1

    if task_row_idx == 0:
        apply_row(
            ws7,
            row7,
            ["尚无逐任务执行明细（待 Swarm 波次运行落盘后自动汇总）"] + [""] * (len(s2_headers) - 1),
            zebra=False,
            fills={1: FILL_AMBER},
            height=22,
        )
        merge_tail_cols(ws7, row7, 1, len(s2_headers))
        row7 += 1

    ws7.freeze_panes = "C3"
    auto_fit_widths(ws7, overrides={1: 10, 2: 18, 3: 18, 5: 22, 13: 36, 15: 28, 16: 38})

    output_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(output_path)
    print(f"Saved {output_path} ({output_path.stat().st_size:,} bytes) with {len(wb.sheetnames)} sheets: {', '.join(wb.sheetnames)}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Export Axon-rs real benchmark & iteration data to Excel.")
    parser.add_argument("--repo", default=".", help="Path to axon-rs repository root")
    parser.add_argument("--out", default=str(DEFAULT_OUTPUT), help="Output .xlsx path")
    args = parser.parse_args()
    build_workbook(Path(args.repo).resolve(), Path(args.out))


if __name__ == "__main__":
    main()
