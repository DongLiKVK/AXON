"""Trusted local review bridge. The private roots have a single writer."""

import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time


_JOB = re.compile(r'job_[0-9a-fA-F]{16}')
_HEAD = re.compile(r'[0-9a-f]{40}(?:[0-9a-f]{24})?')
_DIGEST = re.compile(r'[0-9a-f]{64}')
_HOST = re.compile(r'[A-Za-z0-9_.-]{1,64}')
_RESERVED = re.compile(r'(?:CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|(?:COM|LPT)[0-9¹²³])', re.I)
_FIELDS = {'task', 'attempt', 'job', 'base', 'model', 'policy', 'sha256',
           'budget', 'used', 'session'}
_POLICIES = ('mapping-v1', 'cargo-v1')
_FORBIDDEN_RUST = re.compile(
    r'\b(?:include|include_str|include_bytes)\s*!'
    r'|#\s*!?\s*\[\s*path\b'
    r'|#\s*!?\s*\[[^\]]*\bpath\s*='
)
_SAFE_ENV_KEYS = (
    'PATH', 'SystemRoot', 'WINDIR', 'COMSPEC', 'PATHEXT',
    'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA', 'APPDATA',
    'HOMEDRIVE', 'HOMEPATH', 'HOME', 'RUSTUP_HOME', 'CARGO_HOME',
)
_SENSITIVE_MARKERS = (
    '仅供验收', '仅用于验收', '验收专用', '验收保留', '保留段落',
    '独立盲验', '盲验材料', '盲验', '盲测答案', '私有答案',
    '参考答案', '标准答案', '隐藏用例', '不要复制', '禁止复制',
    'do not copy', 'acceptance-only', 'blind-test', 'private answer',
)


def _require(condition):
    if not condition:
        raise ValueError('Invalid review data or unsafe path')


def _text(value):
    _require(type(value) is str and value and '\0' not in value)
    return value


def _number(value, minimum):
    _require(type(value) is int and value >= minimum)


def _component(name):
    _text(name)
    _require(not name.endswith((' ', '.')) and not re.search(r'[\x00-\x1f<>:"/\\|?*]', name))
    _require(not _RESERVED.fullmatch(name.split('.')[0].rstrip(' ')))


def _rel_posix(rel):
    _text(rel)
    _require('\\' not in rel and ':' not in rel and not rel.startswith('/') and not rel.endswith('/'))
    parts = rel.split('/')
    for part in parts:
        _component(part)
        _require(part not in ('.', '..'))
    _require(parts[0] not in ('.git', '.cargo', 'target'))
    return rel


def _path(value):
    path = Path(value)
    if os.name == 'nt':
        _require(not path.drive or re.fullmatch('[a-zA-Z]:', path.drive))
        _require(not path.anchor or path.is_absolute())
    if not path.is_absolute():
        path = Path.cwd() / path
    for part in path.parts[1:]:
        _component(part)
    return path


def _check(path, directory):
    info = path.lstat()
    _require(not (getattr(info, 'st_file_attributes', 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT))
    if directory:
        _require(stat.S_ISDIR(info.st_mode))
    else:
        _require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1)


def _directory(value, create=False):
    path = _path(value)
    for part in (*reversed(path.parents), path):
        try:
            _check(part, True)
        except FileNotFoundError:
            if not create:
                raise
            part.mkdir()
            _check(part, True)
    return path


def _tree(root):
    pending = [root]
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                _component(entry.name)
                directory = entry.is_dir(follow_symlinks=False)
                path = Path(entry.path)
                _check(path, directory)
                if directory:
                    pending.append(path)


def _read(path):
    _directory(path.parent)
    _check(path, False)
    return path.read_bytes()


def _optional(path):
    try:
        return _read(path)
    except FileNotFoundError:
        return None


def _object(pairs):
    result = dict(pairs)
    _require(len(result) == len(pairs))
    return result


def _json_value(value):
    if type(value) is dict:
        for key, item in value.items():
            _require(type(key) is str)
            _json_value(item)
    elif type(value) is list:
        for item in value:
            _json_value(item)
    elif type(value) is float:
        _require(math.isfinite(value))
    else:
        _require(value is None or type(value) in (bool, int, str))


def _decode(data):
    obj = json.loads(data.decode('utf-8'), object_pairs_hook=_object)
    _require(type(obj) is dict)
    _json_value(obj)
    return obj


def _encode(obj):
    _json_value(obj)
    return json.dumps(obj, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('ascii')


def _git(root, *args):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith('GIT_')}
    env.update(GIT_OPTIONAL_LOCKS='0', GIT_TERMINAL_PROMPT='0',
               GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull)
    command = ['git', '-C', str(root), '-c', 'core.fsmonitor=false',
               '-c', 'core.hooksPath=' + os.devnull, '-c', 'core.untrackedCache=false',
               '-c', 'diff.ignoreSubmodules=none', *args]
    return subprocess.run(command, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0), env=env,
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, check=True, timeout=60).stdout


def _head(root):
    _require(_git(root, 'rev-parse', '--show-prefix') == b'\n')
    head = _git(root, 'rev-parse', '--verify', 'HEAD^{commit}').decode('ascii').strip()
    _require(_HEAD.fullmatch(head))
    return head


def _worktree(folder, receipt, worktrees_root=None):
    root = _directory(worktrees_root or (Path.home() / '.axon-rs' / 'worktrees'))
    work = Path(_text(receipt.get('worktreePath')))
    _require(work.is_absolute() and root in work.parents)
    work = _directory(work)
    _require(root.resolve(strict=True) in work.resolve(strict=True).parents)
    _tree(work)
    base = _head(_directory(folder / 'lab'))
    _require(_head(work) == base)
    return base, work


def _report(folder, receipt, worktrees_root=None):
    base, work = _worktree(folder, receipt, worktrees_root)
    status = _git(work, 'status', '--porcelain=v1', '-z', '--untracked-files=all',
                  '--ignore-submodules=none')
    _require(status == b'?? report.json\0')
    return base, _read(work / 'report.json')


def _cargo_files(folder, receipt, cargo_spec, worktrees_root=None):
    _require(isinstance(cargo_spec, dict))
    templates = cargo_spec.get('templateFiles')
    writable = cargo_spec.get('writableFiles')
    _require(isinstance(templates, dict) and 'Cargo.toml' in templates)
    _require(isinstance(writable, list) and 1 <= len(writable) <= 8)
    writable_set = {_rel_posix(p) for p in writable}
    _require(not (writable_set & {'Cargo.toml', 'Cargo.lock', 'API.md', 'build.rs'}))
    _require(all(not p.startswith('tests/') for p in writable_set))
    base, work = _worktree(folder, receipt, worktrees_root)
    lab = _directory(folder / 'lab')
    work_toml = _read(work / 'Cargo.toml').replace(b'\r\n', b'\n')
    lab_toml = _read(lab / 'Cargo.toml').replace(b'\r\n', b'\n')
    _require(work_toml == lab_toml)
    manifest_text = work_toml.decode('utf-8')
    _require('[build]' not in manifest_text and 'build =' not in manifest_text)
    raw_status = _git(work, 'status', '--porcelain=v1', '-z', '--untracked-files=all',
                      '--ignore-submodules=none')
    if raw_status:
        entries = [item for item in raw_status.split(b'\0') if item]
        for raw_entry in entries:
            _require(len(raw_entry) > 3 and raw_entry[2:3] == b' ')
            code = raw_entry[:2].decode('ascii')
            rel = raw_entry[3:].decode('utf-8')
            _require(code in (' M', 'M ', 'MM', 'A ', '??') and rel in writable_set)
    allow_includes = cargo_spec.get('allowIncludeMacros') is True
    collected = {}
    for rel in sorted(writable_set):
        target = work / Path(*rel.split('/'))
        fallback = lab / Path(*rel.split('/'))
        source = target if target.exists() else fallback
        _require(source.exists())
        data = _read(source)
        _require(b'\0' not in data)
        text = data.decode('utf-8').replace('\r\n', '\n')
        if not allow_includes:
            _require(_FORBIDDEN_RUST.search(text) is None)
        collected[rel] = text
    return base, collected


def _sanitize_log(raw_text, crate_dir):
    cleaned_lines = []
    crate_str = str(crate_dir)
    for raw_line in raw_text.splitlines():
        line = raw_line.replace(crate_str, '<crate>').strip()
        if not line:
            continue
        lower = line.lower()
        if any(marker.lower() in lower for marker in _SENSITIVE_MARKERS):
            continue
        if '--> tests/' in line or '--> tests\\' in line:
            continue
        line = re.sub(r'tests[/\\][^\s:]+', '<test-gate>', line)
        line = re.sub(r'--test\s+\S+', '--test <test-gate>', line)
        if (line.startswith('error') or line.startswith('--> src/')
                or line.startswith('--> src\\')
                or (line.startswith('test ') and line.endswith('FAILED'))
                or 'panicked at' in line or 'assertion' in line):
            cleaned_lines.append(line[:200])
        if len(cleaned_lines) >= 6:
            break
    if not cleaned_lines:
        return '离线受限 Cargo 校验返回非零退出码'
    return ' / '.join(cleaned_lines)


def _write_public_review(folder, task, attempt, job, writable, failed_step, summary):
    scope = ', '.join(f'`{p}`' for p in writable)
    lines = [
        f'# Lydi 代码候选复核退回报告（第{attempt}轮复核）',
        '',
        f'- 任务单号：`{task}`',
        f'- 作业编号：`{job}`',
        '',
    ]
    if failed_step == 'ok':
        lines.extend([
            '## 1.0 通过受限 Cargo 门禁校验',
            '',
            f'- 涉及范围：{scope}',
            '- 实际结果：测试通过，无异常',
        ])
    else:
        clean_summary = summary.replace('。', ' ').replace('；', ' ').replace(';', ' ')
        lines.extend([
            f'## 1.1 P1 代码候选未通过受限 Cargo {failed_step} 门禁',
            '',
            '- 优先级：P1',
            f'- 涉及范围：{scope}',
            f'- 触发步骤：执行离线双线程受限 cargo {failed_step} 门禁校验',
            f'- 实际结果：门禁步骤 {failed_step} 执行失败，公开诊断摘要为 {clean_summary}',
            '- 预期结果：仅在允许的可写源码文件内修复编译、Clippy 警告与失败断言',
            '- 验收条件：cargo check、cargo clippy -D warnings 与 cargo test 全部零错误通过',
        ])
    _atomic(folder / 'public_review.md', ('\n'.join(lines) + '\n').encode('utf-8'))


def _evaluate_cargo(folder, task, attempt, job, candidate_files, cargo_spec,
                    locks_dir, host_name):
    _require(_HOST.fullmatch(_text(host_name)))
    cache_path = folder / 'cargo_eval.json'
    cached_raw = _optional(cache_path)
    if cached_raw is not None:
        cached = _decode(cached_raw)
        actual = cached.get('actual')
        oracle = cached.get('oracle')
        _require(isinstance(actual, dict) and isinstance(oracle, dict)
                 and actual.get('id') == job and oracle.get('id') == job)
        return _encode(actual), _encode(oracle)

    templates = cargo_spec['templateFiles']
    acceptance = cargo_spec.get('acceptanceTests') or {}
    _require(isinstance(acceptance, dict))
    for rel, content in acceptance.items():
        _rel_posix(rel)
        _require(type(content) is str and '\0' not in content)

    locks_path = _directory(locks_dir, create=True)
    guard_py = Path(__file__).resolve().with_name('guard.py')
    runner = cargo_spec.get('runnerCommand')
    steps = cargo_spec.get('steps') or [
        ['check', '--offline', '--jobs', '2'],
        ['clippy', '--all-targets', '--offline', '--jobs', '2', '--', '-D', 'warnings'],
        ['test', '--offline', '--jobs', '2', '--', '--test-threads', '2'],
    ]
    crate_tmp = tempfile.TemporaryDirectory(prefix='synoe-cv1-crate-')
    target_tmp = tempfile.TemporaryDirectory(prefix='synoe-cv1-target-')
    try:
        crate_dir = Path(crate_tmp.name)
        target_dir = Path(target_tmp.name)
        merged = dict(templates)
        merged.update(candidate_files)
        merged.update(acceptance)
        for rel, text in sorted(merged.items()):
            dest = crate_dir / Path(*rel.split('/'))
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(text.encode('utf-8'))

        env = {k: os.environ[k] for k in _SAFE_ENV_KEYS if k in os.environ}
        env['CARGO_TARGET_DIR'] = str(target_dir)
        started = time.monotonic()
        failed_step = 'ok'
        summary = 'verified'
        for step_args in steps:
            _require(isinstance(step_args, list) and step_args)
            step_name = str(step_args[0])
            log_file = crate_dir / f'cargo-{step_name}.log'
            if runner is not None:
                cmd = [*runner, str(locks_path), str(crate_dir), str(log_file), *step_args]
            else:
                cmd = [sys.executable, '-I', '-B', str(guard_py),
                       str(locks_path), str(crate_dir), str(log_file), *step_args]
            proc = subprocess.run(cmd, cwd=Path(__file__).resolve().parent, env=env,
                                  creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
                                  stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, timeout=180)
            if proc.returncode != 0:
                failed_step = step_name
                raw_log = log_file.read_text(encoding='utf-8', errors='replace') if log_file.is_file() else ''
                summary = _sanitize_log(raw_log, crate_dir)
                break
        elapsed = max(0, int(round(time.monotonic() - started)))
    finally:
        target_tmp.cleanup()
        crate_tmp.cleanup()
        shutil.rmtree(target_dir, ignore_errors=True)
        shutil.rmtree(crate_dir, ignore_errors=True)

    state = 'passed' if failed_step == 'ok' else 'failed'
    actual = dict(id=job, host=host_name, state=state, seconds=elapsed)
    oracle = dict(id=job, host=host_name, state='passed', seconds=elapsed)
    _write_public_review(folder, task, attempt, job, sorted(candidate_files.keys()),
                         failed_step, summary)
    _atomic(cache_path, _encode(dict(actual=actual, oracle=oracle,
                                     failedStep=failed_step, summary=summary,
                                     files=candidate_files)))
    return _encode(actual), _encode(oracle)


def _validate(record):
    _require(type(record) is dict and record.keys() == _FIELDS)
    _component(record['task'])
    _number(record['attempt'], 0)
    _require(_JOB.fullmatch(_text(record['job'])))
    _require(_HEAD.fullmatch(_text(record['base'])))
    _text(record['model'])
    _require(record['policy'] in _POLICIES)
    _require(_DIGEST.fullmatch(_text(record['sha256'])))
    _number(record['budget'], 1)
    _number(record['used'], 1)
    _require(record['used'] <= record['budget'])
    _text(record['session'])


def _atomic(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            stream.close()
            temp.unlink()
            raise
    try:
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def _publish(review, record, report, oracle):
    job = record['job'] + '.json'
    task = record['task'] + '.json'
    data = _encode(record)
    writes = []
    for kind, name, payload in [('candidates', job, report), ('oracle', job, oracle),
                                ('trusted', job, data), ('current', task, data),
                                ('requests', job, data)]:
        path = _directory(review / kind, create=True) / name
        old = _optional(path)
        if old == payload:
            continue
        if old is not None:
            _require(kind == 'current')
            previous = _decode(old)
            _validate(previous)
            _require(previous['task'] == record['task'] and
                     previous['attempt'] + 1 == record['attempt'])
        writes.append((path, payload))
    for path, payload in writes:
        _atomic(path, payload)


def bind(folder, review, session, task, attempt, prior, budget, model, oracle,
         *, policy='mapping-v1', cargo_spec=None, locks_dir=None,
         host_name='local-guard', worktrees_root=None):
    folder = _directory(folder)
    _component(task)
    _text(session)
    _text(model)
    _number(attempt, 0)
    _number(prior, 0)
    _number(budget, 1)
    _require(policy in _POLICIES)
    phase = _decode(_read(folder / 'phase.json'))
    _require(phase.get('costTier') == 'free_pool' and phase.get('status') == 'completed'
             and phase.get('usageComplete') is True and phase.get('plannerModel') == model)
    tokens = phase.get('totalTokensUsed')
    _number(tokens, 1)
    used = prior + tokens
    _require(used <= budget)
    tasks = phase.get('tasks')
    _require(type(tasks) is list and len(tasks) == 1 and type(tasks[0]) is dict)
    receipt = tasks[0].get('receipt')
    _require(type(receipt) is dict and receipt.get('status') == 'completed'
             and receipt.get('model') == model)
    job = _text(receipt.get('jobId'))
    _require(_JOB.fullmatch(job))
    if policy == 'mapping-v1':
        _require(type(oracle) is dict)
        oracle_bytes = _encode(oracle)
        _require(receipt.get('ownedFiles') == ['report.json'])
        base, candidate_bytes = _report(folder, receipt, worktrees_root)
    else:
        _require(isinstance(cargo_spec, dict) and locks_dir is not None)
        expected_owned = sorted(cargo_spec.get('writableFiles') or [])
        _require(sorted(receipt.get('ownedFiles') or []) == expected_owned)
        base, candidate_files = _cargo_files(folder, receipt, cargo_spec, worktrees_root)
        candidate_bytes, oracle_bytes = _evaluate_cargo(
            folder, task, attempt, job, candidate_files, cargo_spec,
            locks_dir, host_name,
        )
    record = dict(task=task, attempt=attempt, job=job, base=base, model=model,
                  policy=policy, sha256=hashlib.sha256(candidate_bytes).hexdigest(),
                  budget=budget, used=used, session=session)
    _validate(record)
    _publish(_directory(review, create=True), record, candidate_bytes, oracle_bytes)
    return record


def verdict(review, binding):
    _validate(binding)
    review = _directory(review)
    job = binding['job'] + '.json'
    raw = _optional(review / 'decisions' / job)
    if raw is None:
        return None
    result = _decode(raw)
    decision = result.get('decision')
    _require(decision in ('accepted', 'returned', 'manual'))
    _validate(result.get('binding'))
    _require(result['binding'] == binding)
    expected = _encode(binding)
    _require(_read(review / 'trusted' / job) == expected)
    _require(_read(review / 'current' / (binding['task'] + '.json')) == expected)
    candidate = _read(review / 'candidates' / job)
    _require(hashlib.sha256(candidate).hexdigest() == binding['sha256'])
    oracle = _read(review / 'oracle' / job)
    _decode(oracle)
    proof = hashlib.sha256(candidate)
    proof.update(oracle)
    proof.update(decision.encode('ascii'))
    _require(result.get('proof') == proof.hexdigest())
    return result
