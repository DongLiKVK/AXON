"""Bridge Lydi public rejection metadata to Ortu G0.1 formalizer rework drafts."""

import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile


_JOB = re.compile(r'job_[0-9a-fA-F]{16}')
_DIGEST = re.compile(r'[0-9a-f]{64}')

_ORTU_RUNNER = """import json, pathlib, sys
args = json.loads(sys.stdin.read())
sys.path.insert(0, args['ortu_root'])
from src.formalizer import formalize_report
res = formalize_report(
    report_path=pathlib.Path(args['report_path']),
    out_dir=pathlib.Path(args['out_dir']),
    project=args['project'],
    legacy_id=args.get('legacy_id'),
    target_version=args.get('target_version'),
    family=args.get('family'),
    repo_root=pathlib.Path(args['repo_root']),
)
print(json.dumps({
    'md_path': str(res.md_path),
    'json_path': str(res.json_path),
    'manifest_path': str(res.manifest_path),
    'created': res.created,
    'skipped_existing': res.skipped_existing,
    'version_index': res.version_index,
    'source_sha256': res.source_sha256,
    'previous_sha256': res.previous_sha256,
    'remediation_count': res.payload['summary']['remediation_count'],
    'redacted_count': res.payload['summary']['redacted_count'],
}, ensure_ascii=False))
"""


def _check_regular_dir(path, create=False):
    for part in (*reversed(path.parents), path):
        try:
            info = part.lstat()
        except FileNotFoundError:
            if not create:
                raise
            part.mkdir()
            info = part.lstat()
        reparse = getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0x400)
        if not stat.S_ISDIR(info.st_mode) or (getattr(info, 'st_file_attributes', 0) & reparse):
            raise ValueError('Unsafe directory in rework workspace')
    return path


def _atomic_write(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            stream.close()
            temp.unlink(missing_ok=True)
            raise
    try:
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def _compose_report(prev_folder, task, prev_attempt, last_verdict, writable_files):
    job = str((last_verdict or {}).get('job') or '')
    reason = str((last_verdict or {}).get('reason') or 'verification failed')
    proof = str((last_verdict or {}).get('proof') or '')
    if not _JOB.fullmatch(job) or not _DIGEST.fullmatch(proof):
        raise ValueError('Invalid previous verdict metadata')
    public_md = prev_folder / 'public_review.md'
    if public_md.is_file() and not public_md.is_symlink():
        body = public_md.read_text(encoding='utf-8')
    else:
        scope = ', '.join(f'`{p}`' for p in (writable_files or ['report.json']))
        clean_reason = reason.replace('。', ' ').replace('；', ' ')
        body = '\n'.join([
            f'# Lydi 候选复核退回报告（第{prev_attempt}轮复核）',
            '',
            f'- 任务单号：`{task}`',
            f'- 作业编号：`{job}`',
            '',
            '## RV1-01 P1 候选产物未通过 Lydi 独立验收',
            '',
            '- 优先级：P1',
            f'- 涉及范围：{scope}',
            '- 触发步骤：执行 Lydi 独立复核裁决',
            f'- 实际结果：独立裁决退回，公开退回原因为 {clean_reason}',
            '- 预期结果：按 API.md 规范修正候选产物并通过全部验收条件',
            '- 验收条件：重新提交后 Lydi 独立裁决为 accepted',
            '',
        ])
    meta_block = '\n'.join([
        f'- 独立裁决状态：`returned`（公开原因：`{reason}`）',
        f'- 独立裁决证明：`{proof}`',
        '',
    ])
    lines = body.splitlines()
    insert_at = 1 if lines and lines[0].startswith('#') else 0
    merged = lines[:insert_at + 1] + [''] + meta_block.splitlines() + lines[insert_at + 1:]
    return '\n'.join(merged).rstrip() + '\n'


def _format_rework_appendix(payload, version_index):
    items = payload.get('remediation_items') or []
    checks = payload.get('verification_checklist') or []
    out = [
        '',
        f'## Ortu 自动返工整改单（草稿 v{version_index}）',
        '',
        f'上一轮候选已被 Lydi 独立验收退回。以下整改项（共 {len(items)} 项）为权威补充规范，优先于前文未尽细节（不存在规范冲突，切勿停机）；当前源码已保留上一轮实现，请仅使用文件编辑工具就地修复并保存：',
    ]
    for item in items:
        out.extend([
            f"- [{item['original_id']}] ({item['priority']}) {item['title']}",
            f"  - 涉及范围：{item['scope']}",
            f"  - 触发步骤：{item['trigger_steps']}",
            f"  - 实际结果：{item['actual_result']}",
            f"  - 预期结果：{item['expected_result']}",
            f"  - 验收条件：{item['acceptance_criteria']}",
        ])
    if checks:
        out.append('- 复验清单：')
        for chk in checks:
            out.append(f"  - {chk['original_id']}：{chk['check_focus']}")
    return '\n'.join(out)


def build_rework_brief(base, attempt, task, last_verdict, cargo_spec, config):
    if type(attempt) is not int or attempt < 2:
        raise ValueError('Rework requires attempt >= 2')
    prev_attempt = attempt - 1
    prev_folder = _check_regular_dir(base / str(prev_attempt))
    receipt_path = prev_folder / 'ortu_rework.json'
    if receipt_path.is_file() and not receipt_path.is_symlink():
        cached = json.loads(receipt_path.read_text(encoding='utf-8'))
        draft_json = Path(cached['json_path'])
        payload = json.loads(draft_json.read_text(encoding='utf-8'))
        return _format_rework_appendix(payload, int(cached['version_index']))

    ortu_cfg = config.get('ortu')
    if not isinstance(ortu_cfg, str) or not ortu_cfg.strip():
        return '\nPrevious attempt returned by review: acceptance criteria not met.'
    ortu_root = Path(ortu_cfg).resolve(strict=True)
    if not (ortu_root / 'src' / 'formalizer.py').is_file():
        raise ValueError('Ortu formalizer.py not found')

    writable = (cargo_spec or {}).get('writableFiles') or ['report.json']
    report_text = _compose_report(prev_folder, task, prev_attempt, last_verdict, writable)
    _atomic_write(prev_folder / 'ortu_input_report.md', report_text.encode('utf-8'))

    ortu_ws = _check_regular_dir(base / 'ortu_workspace', create=True)
    reports_dir = _check_regular_dir(ortu_ws / 'reports', create=True)
    drafts_dir = _check_regular_dir(ortu_ws / 'drafts', create=True)
    report_path = reports_dir / 'review.md'
    _atomic_write(report_path, report_text.encode('utf-8'))

    project = str((cargo_spec or {}).get('project') or config.get('project') or 'Axon')
    req_payload = {
        'ortu_root': str(ortu_root),
        'report_path': str(report_path),
        'out_dir': str(drafts_dir),
        'project': project,
        'legacy_id': f'R1 · v{prev_attempt}',
        'target_version': (cargo_spec or {}).get('targetVersion'),
        'family': '自主工程',
        'repo_root': str(ortu_ws),
    }
    env = {key: os.environ[key] for key in ('PATH', 'SystemRoot', 'WINDIR',
           'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA', 'APPDATA') if key in os.environ}
    proc = subprocess.run(
        [sys.executable, '-I', '-B', '-X', 'utf8', '-c', _ORTU_RUNNER],
        cwd=ortu_ws, env=env, input=json.dumps(req_payload), text=True,
        encoding='utf-8', creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True, timeout=30,
    )
    meta = json.loads(proc.stdout.strip())
    draft_json = Path(meta['json_path'])
    if not draft_json.is_file() or draft_json.is_symlink():
        raise ValueError('Missing Ortu draft JSON')
    payload = json.loads(draft_json.read_text(encoding='utf-8'))
    if int(payload['summary']['remediation_count']) < 1:
        raise ValueError('Ortu formalizer produced zero actionable remediation items')
    _atomic_write(receipt_path, json.dumps(meta, ensure_ascii=False, indent=2).encode('utf-8'))
    return _format_rework_appendix(payload, int(meta['version_index']))
