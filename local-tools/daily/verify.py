"""Trusted local review bridge. The private roots have a single writer."""

import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile


_JOB = re.compile(r'job_[0-9a-fA-F]{16}')
_HEAD = re.compile(r'[0-9a-f]{40}(?:[0-9a-f]{24})?')
_DIGEST = re.compile(r'[0-9a-f]{64}')
_RESERVED = re.compile(r'(?:CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|(?:COM|LPT)[0-9¹²³])', re.I)
_FIELDS = {'task', 'attempt', 'job', 'base', 'model', 'policy', 'sha256',
           'budget', 'used', 'session'}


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
    # Run from the trusted host cwd, not from the candidate directory.
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith('GIT_')}
    env.update(GIT_OPTIONAL_LOCKS='0', GIT_TERMINAL_PROMPT='0',
               GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull)
    command = ['git', '-C', str(root), '-c', 'core.fsmonitor=false',
               '-c', 'core.hooksPath=' + os.devnull, '-c', 'core.untrackedCache=false',
               '-c', 'diff.ignoreSubmodules=none', *args]
    return subprocess.run(command, creationflags=subprocess.CREATE_NO_WINDOW, env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          check=True, timeout=60).stdout


def _head(root):
    _require(_git(root, 'rev-parse', '--show-prefix') == b'\n')
    head = _git(root, 'rev-parse', '--verify', 'HEAD^{commit}').decode('ascii').strip()
    _require(_HEAD.fullmatch(head))
    return head


def _report(folder, receipt):
    root = _directory(Path.home() / '.axon-rs' / 'worktrees')
    work = Path(_text(receipt.get('worktreePath')))
    _require(work.is_absolute() and root in work.parents)
    work = _directory(work)
    _require(root.resolve(strict=True) in work.resolve(strict=True).parents)
    _tree(work)
    base = _head(_directory(folder / 'lab'))
    _require(_head(work) == base)
    status = _git(work, 'status', '--porcelain=v1', '-z', '--untracked-files=all',
                  '--ignore-submodules=none')
    _require(status == b'?? report.json\0')
    return base, _read(work / 'report.json')


def _validate(record):
    _require(type(record) is dict and record.keys() == _FIELDS)
    _component(record['task'])
    _number(record['attempt'], 0)
    _require(_JOB.fullmatch(_text(record['job'])))
    _require(_HEAD.fullmatch(_text(record['base'])))
    _text(record['model'])
    _require(record['policy'] == 'mapping-v1')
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
    # Preflight even the final request before changing any existing state.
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


def bind(folder, review, session, task, attempt, prior, budget, model, oracle):
    folder = _directory(folder)
    _component(task)
    _text(session)
    _text(model)
    _number(attempt, 0)
    _number(prior, 0)
    _number(budget, 1)
    _require(type(oracle) is dict)
    oracle_bytes = _encode(oracle)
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
             and receipt.get('model') == model and receipt.get('ownedFiles') == ['report.json'])
    job = _text(receipt.get('jobId'))
    _require(_JOB.fullmatch(job))
    base, report = _report(folder, receipt)
    record = dict(task=task, attempt=attempt, job=job, base=base, model=model,
                  policy='mapping-v1', sha256=hashlib.sha256(report).hexdigest(),
                  budget=budget, used=used, session=session)
    _validate(record)
    _publish(_directory(review, create=True), record, report, oracle_bytes)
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
    _require(decision in ('accepted', 'returned'))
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
