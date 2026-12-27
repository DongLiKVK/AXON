"""自举迭代评分与测试记录写入工具。

在共享看板的 `<main class="container">` 后插入或更新响应式中文 `<details>` 区块，
复用同目录 `axon_memory.py` 的锁、解码与历史校验逻辑，保留页面其余字节不变。
"""
import argparse
from datetime import datetime
import html
import importlib.util
import json
import math
import os
from pathlib import Path
import secrets
import sys
import tempfile
import time

MAIN_OPEN = b'<main class="container">'
START_MARKER = b"<!-- AXON_BOOTSTRAP_TRACE_START -->"
END_MARKER = b"<!-- AXON_BOOTSTRAP_TRACE_END -->"
DATA_TAG = b'<script type="application/json" id="axonBootstrapTraceData">'
SCRIPT_END = b"</script>"
DETAILS_OPEN = b'<details id="axonBootstrapTrace"'
DETAILS_CLOSE = b"</details>"
SECTION_TITLE = "自举迭代 · 评分与测试"

REQUIRED_STR_FIELDS = (
    "id",
    "date",
    "base",
    "commit",
    "title",
    "tests",
    "evidence",
    "runtime",
)
SCORE_FIELDS = ("scoreBefore", "scoreAfter", "scoreNote")
ALLOWED_KEYS = frozenset(REQUIRED_STR_FIELDS + SCORE_FIELDS)


def load_axon_memory():
    """按绝对路径加载同目录 axon_memory.py，兼容 python -I 隔离模式。"""
    path = Path(__file__).resolve().with_name("axon_memory.py")
    spec = importlib.util.spec_from_file_location("axon_memory", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"无法加载同目录模块：{path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _reject_json_constant(token):
    raise ValueError(f"JSON 包含非法数值常量：{token}")


def _loads_strict(raw):
    try:
        return json.loads(raw, parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"JSON 解析失败：{exc}") from exc


def _validate_score(name, value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} 必须为 0..10 的数字或 null")
    if not math.isfinite(value) or value < 0 or value > 10:
        raise ValueError(f"{name} 超出有效范围 0..10")
    return value


def validate_record(data):
    """校验单条自举迭代记录并返回规范化字典。"""
    if not isinstance(data, dict):
        raise ValueError("记录必须是 JSON 对象")
    extra = sorted(set(data) - ALLOWED_KEYS)
    if extra:
        raise ValueError(f"记录包含未定义字段：{', '.join(extra)}")
    missing = [k for k in REQUIRED_STR_FIELDS + SCORE_FIELDS if k not in data]
    if missing:
        raise ValueError(f"记录缺少必填字段：{', '.join(missing)}")

    record = {}
    for key in REQUIRED_STR_FIELDS:
        val = data[key]
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"字段 {key} 必须为非空字符串")
        cleaned = val.strip()
        if key == "id" and any(ord(ch) < 32 for ch in cleaned):
            raise ValueError("字段 id 不能包含控制字符")
        record[key] = cleaned

    before = _validate_score("scoreBefore", data["scoreBefore"])
    after = _validate_score("scoreAfter", data["scoreAfter"])
    note = data["scoreNote"]
    if not isinstance(note, str):
        raise ValueError("字段 scoreNote 必须为字符串")
    note = note.strip()
    if (before is None or after is None or before == after) and not note:
        raise ValueError("评分未变化或未评估时，scoreNote 必须说明原因")

    record["scoreBefore"] = before
    record["scoreAfter"] = after
    record["scoreNote"] = note
    return record


def _format_num(value):
    text = f"{float(value):.4f}".rstrip("0").rstrip(".")
    return "0" if text in ("", "-0") else text


def format_score_summary(record):
    """仅展示提供的分数；仅当两项均为可比数字时展示变化量，绝不自动改分。"""
    before = record["scoreBefore"]
    after = record["scoreAfter"]
    b_str = _format_num(before) if before is not None else "未评"
    a_str = _format_num(after) if after is not None else "未评"
    if before is not None and after is not None:
        delta = round(float(after) - float(before), 4)
        if delta > 0:
            delta_str = f"+{_format_num(delta)}"
        elif delta < 0:
            delta_str = f"-{_format_num(abs(delta))}"
        else:
            delta_str = "0"
        return f"{b_str} → {a_str}（变化 {delta_str}）"
    return f"{b_str} → {a_str}"


def _encode_json_payload(records):
    payload = json.dumps(records, ensure_ascii=False, separators=(",", ":"))
    return (
        payload.replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
    )


def _esc(value):
    return html.escape(str(value), quote=True)


def render_section(records):
    """渲染响应式紧凑中文 <details> 区块（UTF-8 bytes）。"""
    latest = records[-1]
    latest_score = format_score_summary(latest)
    latest_note = latest["scoreNote"]
    count = len(records)

    items_html = []
    for idx, rec in enumerate(reversed(records)):
        is_latest = idx == 0
        score_text = format_score_summary(rec)
        note_html = (
            f'<div class="axon-bt-note"><strong>评分说明：</strong>{_esc(rec["scoreNote"])}</div>'
            if rec["scoreNote"]
            else ""
        )
        badge = '<span class="axon-bt-badge">最新</span>' if is_latest else ""
        items_html.append(
            f'<article class="axon-bt-item" data-trace-id="{_esc(rec["id"])}">'
            f'<div class="axon-bt-head">'
            f'<span class="axon-bt-title">{badge}{_esc(rec["title"])}</span>'
            f'<span class="axon-bt-score">{_esc(score_text)}</span>'
            f"</div>"
            f'<div class="axon-bt-meta">'
            f'<span>ID: <code>{_esc(rec["id"])}</code></span>'
            f'<span>日期: {_esc(rec["date"])}</span>'
            f'<span>基线: <code>{_esc(rec["base"])}</code></span>'
            f'<span>提交: <code>{_esc(rec["commit"])}</code></span>'
            f"</div>"
            f"{note_html}"
            f'<div class="axon-bt-row"><strong>测试：</strong>{_esc(rec["tests"])}</div>'
            f'<div class="axon-bt-row"><strong>证据：</strong>{_esc(rec["evidence"])}</div>'
            f'<div class="axon-bt-row"><strong>环境：</strong>{_esc(rec["runtime"])}</div>'
            f"</article>"
        )

    summary_note = f" · {_esc(latest_note)}" if latest_note else ""
    style = (
        "<style>"
        "#axonBootstrapTrace{margin:12px 0 16px;padding:10px 14px;border:1px solid rgba(128,128,128,.3);"
        "border-radius:10px;background:rgba(128,128,128,.06);font-size:13px;line-height:1.5;}"
        "#axonBootstrapTrace>summary{cursor:pointer;display:flex;flex-wrap:wrap;gap:6px 12px;"
        "align-items:baseline;font-weight:600;list-style-position:outside;}"
        "#axonBootstrapTrace .axon-bt-sum-meta{font-weight:400;opacity:.85;overflow-wrap:anywhere;}"
        "#axonBootstrapTrace .axon-bt-list{margin-top:10px;display:grid;gap:8px;}"
        "#axonBootstrapTrace .axon-bt-item{padding:9px 11px;border:1px solid rgba(128,128,128,.22);"
        "border-radius:8px;background:rgba(128,128,128,.04);overflow-wrap:anywhere;}"
        "#axonBootstrapTrace .axon-bt-head{display:flex;flex-wrap:wrap;justify-content:space-between;"
        "gap:4px 10px;margin-bottom:4px;font-weight:600;}"
        "#axonBootstrapTrace .axon-bt-badge{display:inline-block;margin-right:6px;padding:1px 6px;"
        "border-radius:4px;font-size:11px;background:rgba(59,130,246,.18);}"
        "#axonBootstrapTrace .axon-bt-meta{display:flex;flex-wrap:wrap;gap:4px 12px;font-size:12px;opacity:.82;margin-bottom:4px;}"
        "#axonBootstrapTrace .axon-bt-row,#axonBootstrapTrace .axon-bt-note{font-size:12.5px;margin-top:3px;}"
        "@media (max-width:640px){#axonBootstrapTrace{padding:8px 10px;}"
        "#axonBootstrapTrace .axon-bt-head{flex-direction:column;}}"
        "</style>"
    )

    body = (
        f'<details id="axonBootstrapTrace" class="axon-bt">'
        f"{style}"
        f"<summary>"
        f'<span class="axon-bt-sum-title">{_esc(SECTION_TITLE)}</span>'
        f'<span class="axon-bt-sum-meta">'
        f"最新（{_esc(latest['date'])}）：{_esc(latest['title'])} · 评分 {_esc(latest_score)}{summary_note}"
        f" · 测试 {_esc(latest['tests'])} · 共 {count} 条"
        f"</span>"
        f"</summary>"
        f'<div class="axon-bt-list">{"".join(items_html)}</div>'
        f'<script type="application/json" id="axonBootstrapTraceData">'
        f"{_encode_json_payload(records)}"
        f"</script>"
        f"</details>"
    )
    return START_MARKER + b"\n" + body.encode("utf-8") + b"\n" + END_MARKER


def _parse_existing_records(block):
    if block.count(DATA_TAG) != 1:
        raise ValueError("自举记录区块缺少唯一的 JSON 数据标签")
    if block.count(DETAILS_OPEN) != 1 or block.count(DETAILS_CLOSE) != 1:
        raise ValueError("自举记录区块的 <details> 标签缺失或重复")
    _, after_tag = block.split(DATA_TAG, 1)
    raw, marker, _ = after_tag.partition(SCRIPT_END)
    if not marker:
        raise ValueError("自举记录 JSON 数据区缺少结束标签")
    parsed = _loads_strict(raw.decode("utf-8"))
    if not isinstance(parsed, list):
        raise ValueError("自举记录数据区应为数组")
    records = []
    seen = set()
    for item in parsed:
        rec = validate_record(item)
        if rec["id"] in seen:
            raise ValueError(f"看板中存在重复的自举记录 ID：{rec['id']}")
        seen.add(rec["id"])
        records.append(rec)
    return records


def inspect_page(page_bytes, axon_memory):
    """校验看板结构，返回 (prefix_bytes, existing_records, suffix_bytes, events)。"""
    left_ev, page_events, right_ev = axon_memory.decode(page_bytes)
    # 确认 <main class="container"> 唯一且不在迭代 JSON 数据区内
    if page_bytes.count(MAIN_OPEN) != 1:
        raise ValueError('看板缺少唯一的 <main class="container"> 标签')
    main_idx = page_bytes.index(MAIN_OPEN)
    main_end = main_idx + len(MAIN_OPEN)

    # 确认 <main class="container"> 未落在 axonIterations 数据区内部
    ev_start = len(left_ev)
    ev_end = len(page_bytes) - len(right_ev)
    if ev_start <= main_idx < ev_end:
        raise ValueError('<main class="container"> 标签位置异常')

    start_count = page_bytes.count(START_MARKER)
    end_count = page_bytes.count(END_MARKER)
    if start_count != end_count or start_count > 1:
        raise ValueError("自举记录区块标记缺失、不匹配或重复")

    if start_count == 0:
        if DATA_TAG in page_bytes or DETAILS_OPEN in page_bytes:
            raise ValueError("检测到孤立或损坏的自举记录标签")
        return page_bytes[:main_end], [], page_bytes[main_end:], page_events

    s_idx = page_bytes.index(START_MARKER)
    e_idx = page_bytes.index(END_MARKER)
    if e_idx < s_idx:
        raise ValueError("自举记录区块起止标记顺序异常")
    if s_idx < main_end or page_bytes[main_end:s_idx].strip() != b"":
        raise ValueError('自举记录区块未紧随 <main class="container"> 之后')

    block_end = e_idx + len(END_MARKER)
    outside = page_bytes[:s_idx] + page_bytes[block_end:]
    if DATA_TAG in outside or DETAILS_OPEN in outside:
        raise ValueError("检测到重复的自举记录标签")

    block = page_bytes[s_idx:block_end]
    records = _parse_existing_records(block)
    return page_bytes[:main_end], records, page_bytes[block_end:], page_events


def _write_backup(original_bytes, axon_memory):
    backups_dir = axon_memory.ARCHIVE / "backups"
    if axon_memory.linked(backups_dir):
        raise ValueError("备份目录不可使用符号链接或联接")
    backups_dir.mkdir(exist_ok=True)
    stamp = datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
    backup_path = backups_dir / f"Axon-Rust.{stamp}-{secrets.token_hex(4)}.html.bak"
    if axon_memory.linked(backup_path):
        raise ValueError("备份文件路径不可使用链接")
    with backup_path.open("xb") as handle:
        handle.write(original_bytes)
        handle.flush()
        os.fsync(handle.fileno())
    return backup_path


def _atomic_replace(target, content, original_bytes, root_dir):
    for attempt in range(5):
        with tempfile.NamedTemporaryFile(dir=root_dir, prefix=".axon-trace-", delete=False) as tmp:
            temp_path = Path(tmp.name)
            tmp.write(content)
            tmp.flush()
            os.fsync(tmp.fileno())
        try:
            if target.read_bytes() != original_bytes:
                raise OSError("替换前检测到看板已被其他进程修改")
            try:
                os.replace(temp_path, target)
                return
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.12 * (attempt + 1))
        finally:
            temp_path.unlink(missing_ok=True)


def apply_trace_record(record_data, axon_memory=None):
    """校验并写入单条自举迭代记录，返回结果字典。"""
    record = validate_record(record_data)
    am = axon_memory if axon_memory is not None else load_axon_memory()
    if not am.PAGE.is_file():
        raise ValueError("未找到共享看板，请将 AXON_MEMORY_DIR 指向原看板目录")

    with am.exclusive():
        original = am.PAGE.read_bytes()
        prefix, records, suffix, page_events = inspect_page(original, am)
        journal = am.disk_events()
        if page_events != journal:
            raise ValueError("检测到看板与流水历史不一致，已拒绝修改")

        for existing in records:
            if existing["id"] == record["id"]:
                if existing == record:
                    return {
                        "status": "noop",
                        "id": record["id"],
                        "count": len(records),
                        "backup": None,
                    }
                raise ValueError(f"自举记录 ID 冲突：{record['id']}")

        new_records = records + [record]
        section_bytes = render_section(new_records)
        updated = prefix + b"\n" + section_bytes + suffix

        # 写入前自检：确保事件历史与新建区块均完整可解码
        if am.decode(updated)[1] != page_events:
            raise ValueError("写入前自检失败：迭代事件区发生变化")
        _, parsed_after, _, _ = inspect_page(updated, am)
        if parsed_after != new_records:
            raise ValueError("写入前自检失败：自举记录区块未能完整回读")

        backup_path = _write_backup(original, am)
        _atomic_replace(am.PAGE, updated, original, am.ROOT)
        return {
            "status": "updated",
            "id": record["id"],
            "count": len(new_records),
            "backup": backup_path,
        }


def load_input_json(input_path):
    path = Path(input_path)
    if not path.is_file():
        raise ValueError(f"输入文件不存在：{path}")
    raw = path.read_bytes().decode("utf-8")
    return _loads_strict(raw)


def main(argv=None):
    parser = argparse.ArgumentParser(description="将自举迭代评分与测试记录写入 Axon 共享看板")
    parser.add_argument("--input", required=True, type=Path, help="记录 JSON 文件路径")
    args = parser.parse_args(argv)
    data = load_input_json(args.input)
    result = apply_trace_record(data)
    if result["status"] == "noop":
        print(f"NOOP  {result['id']} 已存在且内容一致（共 {result['count']} 条）")
    else:
        print(f"OK    {result['id']} 已写入（共 {result['count']} 条） · 备份 {result['backup'].name}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, OSError, ImportError) as error:
        sys.exit(str(error))
