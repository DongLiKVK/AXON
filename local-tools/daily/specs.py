"""Dynamic spec hot-loading, real-repo bundle export, error codes, and metrics."""

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import time


_SPEC_NAME = re.compile(r'[A-Za-z0-9_-]{1,64}')
_HEAD_HEX = re.compile(r'[0-9a-f]{40}(?:[0-9a-f]{24})?')
_MAX_SPEC_BYTES = 256 * 1024
_SAFE_ENV_KEYS = (
    'PATH', 'SystemRoot', 'WINDIR', 'COMSPEC', 'PATHEXT',
    'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA', 'APPDATA',
    'HOMEDRIVE', 'HOMEPATH', 'HOME', 'RUSTUP_HOME', 'CARGO_HOME',
)
_SENSITIVE = (
    '仅供验收', '仅用于验收', '验收专用', '验收保留', '保留段落',
    '独立盲验', '盲验材料', '盲验', '盲测答案', '私有答案',
    '参考答案', '标准答案', '隐藏用例', '不要复制', '禁止复制',
    'do not copy', 'acceptance-only', 'blind-test', 'private answer',
)
_PY_ERR_PREFIXES = (
    'FAIL:', 'ERROR:', 'AssertionError', 'SyntaxError', 'ImportError',
    'ModuleNotFoundError', 'TypeError', 'ValueError', 'AttributeError',
    'NameError', 'KeyError', 'IndexError', 'RuntimeError',
)


def _no_reparse(path, expect_dir):
    info = path.lstat()
    reparse = getattr(info, 'st_file_attributes', 0) & getattr(
        stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0x400
    )
    if stat.S_ISLNK(info.st_mode) or reparse:
        raise ValueError('Reparse point or symlink rejected')
    if expect_dir and not stat.S_ISDIR(info.st_mode):
        raise ValueError('Expected plain directory')
    if not expect_dir and (not stat.S_ISREG(info.st_mode)
                           or info.st_size <= 0
                           or info.st_size > _MAX_SPEC_BYTES):
        raise ValueError('Invalid or oversized spec file')


def _check_chain(path, expect_dir):
    target = path.absolute()
    for parent in reversed(target.parents):
        if parent.exists():
            _no_reparse(parent, True)
    _no_reparse(target, expect_dir)
    return target


def _parse_strict_json(raw_bytes):
    def unique(pairs):
        out = dict(pairs)
        if len(out) != len(pairs):
            raise ValueError('Duplicate JSON key in spec')
        return out

    def bad_const(_val):
        raise ValueError('Non-finite JSON constant in spec')

    data = json.loads(raw_bytes.decode('utf-8'), object_pairs_hook=unique,
                      parse_constant=bad_const)
    if not isinstance(data, dict):
        raise ValueError('Spec root must be a JSON object')
    return data


def _canonical_sha256(obj):
    raw = json.dumps(obj, ensure_ascii=False, sort_keys=True,
                     separators=(',', ':'), allow_nan=False).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()


def load_spec(root, req, config):
    explicit = req.get('spec')
    spec_name = explicit if explicit is not None else 'default'
    if not isinstance(spec_name, str) or not _SPEC_NAME.fullmatch(spec_name):
        raise ValueError('Invalid spec identifier')
    specs_dir = Path(config.get('specsDir') or (Path(root) / 'specs'))
    candidate_file = specs_dir / (spec_name + '.json')
    spec_obj = None
    source_kind = 'config'
    if specs_dir.exists():
        _check_chain(specs_dir, True)
        if os.path.lexists(candidate_file):
            checked = _check_chain(candidate_file, False)
            spec_obj = _parse_strict_json(checked.read_bytes())
            source_kind = 'hot_file'
    if spec_obj is None:
        if explicit is not None:
            pool = config.get('cargoSpecs')
            if isinstance(pool, dict) and isinstance(pool.get(spec_name), dict):
                spec_obj = dict(pool[spec_name])
        else:
            default_cfg = config.get('cargo')
            if isinstance(default_cfg, dict):
                spec_obj = dict(default_cfg)
    if not isinstance(spec_obj, dict):
        raise KeyError('spec_not_found:' + spec_name)
    digest = _canonical_sha256(spec_obj)
    enriched = dict(spec_obj)
    enriched.setdefault('_specName', spec_name)
    enriched.setdefault('_specSource', source_kind)
    enriched.setdefault('_specSha256', digest)
    return spec_name, digest, enriched


def validate_source_repo(spec, config=None):
    if not isinstance(spec, dict) or not spec.get('sourceRepo'):
        return None
    raw_repo = spec['sourceRepo']
    if not isinstance(raw_repo, str) or not raw_repo.strip():
        raise ValueError('Invalid sourceRepo path')
    repo = Path(raw_repo)
    if not repo.is_absolute():
        raise ValueError('sourceRepo must be an absolute path')
    checked_repo = _check_chain(repo, True).resolve()
    if not (checked_repo / '.git').exists():
        raise ValueError('sourceRepo is not a Git repository')
    _no_reparse(checked_repo / '.git', (checked_repo / '.git').is_dir())
    cfg = config if isinstance(config, dict) else {}
    default_roots = [r'D:\Synoe'] if os.name == 'nt' else ['/tmp', '/working_dir']
    raw_roots = cfg.get('allowedRepoRoots') or default_roots
    allowed = [Path(r).resolve() for r in raw_roots]
    if not any(checked_repo == ar or ar in checked_repo.parents for ar in allowed):
        raise ValueError('sourceRepo outside allowedRepoRoots')
    if spec.get('kind', 'cargo') not in ('cargo', 'python'):
        raise ValueError('Unsupported sourceRepo kind')
    return checked_repo


def sanitize_gate_log(raw_text, crate_dir):
    cleaned_lines = []
    crate_str = str(crate_dir)
    for raw_line in raw_text.splitlines():
        line = raw_line.replace(crate_str, '<crate>').strip()
        if not line:
            continue
        lower = line.lower()
        if any(marker.lower() in lower for marker in _SENSITIVE):
            continue
        if '--> tests/' in line or '--> tests\\' in line:
            continue
        line = re.sub(r'tests[/\\][^\s:"\']+', '<test-gate>', line)
        line = re.sub(r'--test\s+\S+', '--test <test-gate>', line)
        is_rust_diag = (
            line.startswith(('error', '--> src/', '--> src\\'))
            or (line.startswith('test ') and line.endswith('FAILED'))
            or 'panicked at' in line or 'assertion' in line
        )
        if is_rust_diag or line.startswith(_PY_ERR_PREFIXES):
            cleaned_lines.append(line[:200])
        if len(cleaned_lines) >= 6:
            break
    return ' / '.join(cleaned_lines) if cleaned_lines else '离线受限验收门禁返回非零退出码'


def build_public_review_bytes(task, attempt, job, writable, failed_step, summary, kind='cargo'):
    scope = ', '.join(f'`{p}`' for p in writable)
    gate_title = 'Python unittest' if kind == 'python' else 'Cargo'
    pass_cond = (
        '仓库回归单测与独立验收单测全部零错误通过'
        if kind == 'python'
        else 'cargo check、cargo clippy -D warnings 与 cargo test 全部零错误通过'
    )
    lines = [
        f'# Lydi 代码候选复核退回报告（第{attempt}轮复核）', '',
        f'- 任务单号：`{task}`', f'- 作业编号：`{job}`', '',
    ]
    if failed_step == 'ok':
        lines.extend([
            f'## 1.0 通过受限 {gate_title} 门禁校验', '',
            f'- 涉及范围：{scope}', '- 实际结果：测试通过，无异常',
        ])
    else:
        clean_summary = summary.replace('。', ' ').replace('；', ' ').replace(';', ' ')
        lines.extend([
            f'## 1.1 P1 代码候选未通过受限 {gate_title} {failed_step} 门禁', '',
            '- 优先级：P1', f'- 涉及范围：{scope}',
            f'- 触发步骤：执行离线受限 {gate_title} {failed_step} 门禁校验',
            f'- 实际结果：门禁步骤 {failed_step} 执行失败，公开诊断摘要为 {clean_summary}',
            '- 预期结果：仅在允许的可写源码文件内修复错误与失败断言',
            f'- 验收条件：{pass_cond}',
        ])
    return ('\n'.join(lines) + '\n').encode('utf-8')


def materialize_eval_tree(folder, crate_dir, cargo_spec, candidate_files, acceptance, config):
    base_commit = None
    if cargo_spec.get('sourceRepo'):
        sb_path = Path(folder) / 'source_base.json'
        _check_chain(sb_path, False)
        sb = _parse_strict_json(sb_path.read_bytes())
        base_commit = sb.get('baseCommit')
        if not isinstance(base_commit, str) or not _HEAD_HEX.fullmatch(base_commit):
            raise ValueError('Invalid review data or unsafe path')
        source_repo = validate_source_repo(cargo_spec, config)
        env = {k: os.environ[k] for k in _SAFE_ENV_KEYS if k in os.environ}
        env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
                   GIT_TERMINAL_PROMPT='0', GIT_ALLOW_PROTOCOL='file')
        flags = getattr(subprocess, 'CREATE_NO_WINDOW', 0)
        subprocess.run(['git', '-c', 'core.autocrlf=false', 'clone', '--quiet', '--no-hardlinks', str(source_repo), str(crate_dir)],
                       env=env, creationflags=flags, check=True)
        subprocess.run(['git', '-C', str(crate_dir), 'checkout', '-q', base_commit],
                       env=env, creationflags=flags, check=True)
        shutil.rmtree(crate_dir / '.git', ignore_errors=True)
        merged = {}
    else:
        merged = dict(cargo_spec['templateFiles'])
    merged.update(candidate_files)
    merged.update(acceptance)
    for rel, text in sorted(merged.items()):
        dest = crate_dir / Path(*rel.split('/'))
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(text.encode('utf-8'))
    return base_commit


def _scrub(text):
    out = re.sub(r'[A-Za-z]:\\[^\s"\']+', '<path>', str(text or ''))
    out = re.sub(r'/(?:tmp|working_dir)/[^\s"\']+', '<path>', out)
    lower = out.lower()
    for marker in _SENSITIVE:
        if marker.lower() in lower:
            return 'redacted diagnostic'
    return ' '.join(out.split())[:160]


def classify_failure(folder, exc, budget=0, prior=0):
    msg = str(exc or '')
    if msg.startswith("'spec_not_found:") or 'spec_not_found:' in msg:
        name = msg.split('spec_not_found:', 1)[1].strip("'\" ")
        return 'spec_not_found', f'[spec_not_found] Spec {name} missing in specs/ and config.json'
    if folder is not None and (Path(folder) / 'phase.json').is_file():
        try:
            ph = json.loads((Path(folder) / 'phase.json').read_text(encoding='utf-8'))
            reason = str(ph.get('terminationReason') or '')
            used = prior + int(ph.get('totalTokensUsed') or 0)
            if reason == 'budget_token_limit_exceeded' or (budget and used > budget):
                return 'budget_exceeded', f'[budget_exceeded] Token usage {used}/{budget} exceeded ceiling'
            if ph.get('status') in ('failed', 'stopped'):
                tasks = ph.get('tasks') or []
                t_err = tasks[0].get('error') if tasks and isinstance(tasks[0], dict) else ''
                detail = _scrub(reason or t_err or ph.get('error') or 'engine stopped')
                return 'dispatch_failed', f'[dispatch_failed] {detail}'
        except Exception:
            pass
    if isinstance(exc, subprocess.TimeoutExpired):
        return 'gate_timeout', '[gate_timeout] Verification or dispatch subprocess timed out'
    if any(k in msg for k in ('Forbidden writable', 'Unsafe', 'Protected directory',
                              'allowedRepoRoots', 'Reparse point')):
        return 'boundary_rejected', f'[boundary_rejected] {_scrub(msg)}'
    if 'MCP tool failed:' in msg:
        return 'dispatch_failed', f'[dispatch_failed] {_scrub(msg)}'
    if 'Invalid review data' in msg or 'Review binding' in msg:
        return 'verify_rejected', '[verify_rejected] Candidate violated ownership or receipt integrity'
    clean = _scrub(msg) or type(exc).__name__
    return 'internal_error', f'[{type(exc).__name__}] {clean}'


def export_deliverable(root, task, job, proof, spec_name, spec, eval_data, config=None):
    source_repo = validate_source_repo(spec, config)
    if source_repo is None:
        return None
    base_commit = eval_data.get('baseCommit')
    cand_files = eval_data.get('files')
    if not isinstance(base_commit, str) or not isinstance(cand_files, dict) or not cand_files:
        raise ValueError('Missing baseCommit or candidate files for deliverable export')
    out_dir = Path(root) / 'deliverables' / task
    out_dir.mkdir(parents=True, exist_ok=True)
    env = {k: os.environ[k] for k in ('PATH', 'SystemRoot', 'WINDIR', 'COMSPEC',
           'TEMP', 'TMP', 'USERPROFILE', 'HOME') if k in os.environ}
    env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
               GIT_TERMINAL_PROMPT='0', GIT_ALLOW_PROTOCOL='file')
    flags = getattr(subprocess, 'CREATE_NO_WINDOW', 0)
    with tempfile.TemporaryDirectory(prefix='synoe-export-') as td:
        stage = Path(td) / 'repo'
        subprocess.run(['git', '-c', 'core.autocrlf=false', 'clone', '--quiet', '--no-hardlinks', str(source_repo), str(stage)],
                       env=env, creationflags=flags, check=True)
        hooks = (stage / '.git' / 'disabled-hooks').as_posix()
        g = ['git', '-C', str(stage), '-c', 'core.hooksPath=' + hooks, '-c', 'core.autocrlf=false',
             '-c', 'user.name=Synoe Verified Builder', '-c', 'user.email=builder@synoe.local']
        branch = 'candidate/' + task
        subprocess.run([*g, 'checkout', '-q', '-B', branch, base_commit], env=env, creationflags=flags, check=True)
        rels = sorted(cand_files.keys())
        for rel in rels:
            dest = stage / Path(*rel.split('/'))
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(cand_files[rel].replace('\r\n', '\n').encode('utf-8'))
        subprocess.run([*g, 'add', '--', *rels], env=env, creationflags=flags, check=True)
        status = subprocess.check_output([*g, 'status', '--porcelain=v1'], env=env, creationflags=flags, text=True).strip()
        if not status:
            return None
        msg = f'synoe({spec_name}): verified candidate {job} ({task})'
        subprocess.run([*g, 'commit', '-q', '-m', msg], env=env, creationflags=flags, check=True)
        cand_commit = subprocess.check_output([*g, 'rev-parse', 'HEAD'], env=env, creationflags=flags, text=True).strip()
        patch_bytes = subprocess.check_output([*g, 'format-patch', '--stdout', f'{base_commit}..{cand_commit}'],
                                              env=env, creationflags=flags)
        patch_path = out_dir / (task + '.patch')
        bundle_path = out_dir / (task + '.bundle')
        patch_path.write_bytes(patch_bytes)
        subprocess.run([*g, 'bundle', 'create', str(bundle_path), f'{base_commit}..refs/heads/{branch}'],
                       env=env, creationflags=flags, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(['git', '-C', str(source_repo), 'bundle', 'verify', str(bundle_path)],
                       env=env, creationflags=flags, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    meta = {
        'task': task, 'spec': spec_name, 'job': job, 'proof': proof,
        'source_repo': str(source_repo), 'base_commit': base_commit,
        'candidate_commit': cand_commit, 'branch': branch,
        'writable_files': rels, 'patch_path': str(patch_path), 'bundle_path': str(bundle_path),
    }
    (out_dir / 'deliverable.json').write_text(json.dumps(meta, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return meta


def append_metric(root, record):
    row = dict(ts=round(time.time(), 3), **record)
    line = json.dumps(row, ensure_ascii=False, separators=(',', ':'), allow_nan=False) + '\n'
    path = Path(root) / 'metrics.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf-8') as stream:
        stream.write(line)
        stream.flush()
