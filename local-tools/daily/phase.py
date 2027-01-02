"""Private Windows host adapter for one local MCP planning or direct-writer session."""

import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time


_VERSION = '2024-11-05'
_REL_PART = re.compile(r'[A-Za-z0-9_.-]{1,80}')
_FORBIDDEN_WRITABLE = frozenset({
    'Cargo.toml', 'Cargo.lock', 'pyproject.toml', 'API.md', 'build.rs',
})


def _load_sibling(name):
    path = Path(__file__).resolve().with_name(name + '.py')
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _safe_rel(rel, allow_tests=False):
    if (not isinstance(rel, str) or not rel or '\\' in rel or ':' in rel
            or rel.startswith('/') or rel.endswith('/')):
        raise ValueError('Unsafe relative path')
    parts = rel.split('/')
    for part in parts:
        if (not _REL_PART.fullmatch(part) or part in ('.', '..')
                or part.endswith(('.', ' '))):
            raise ValueError('Invalid path segment')
    blocked = ('.git', '.cargo', 'target') if allow_tests else ('.git', '.cargo', 'tests', 'target')
    if parts[0] in blocked:
        raise ValueError('Protected directory in relative path')
    return rel


def should_skip_planner(cargo_spec):
    if not isinstance(cargo_spec, dict):
        return False
    if 'skipPlanner' in cargo_spec:
        return bool(cargo_spec['skipPlanner'])
    if cargo_spec.get('usePlanner') is True:
        return False
    writable = cargo_spec.get('writableFiles')
    return isinstance(writable, list) and 1 <= len(writable) <= 2


def validate_cargo_spec(spec, config=None):
    if not isinstance(spec, dict):
        raise ValueError('Missing cargo specification')
    allow_w_tests = spec.get('allowWritableTests') is True
    writable = spec.get('writableFiles')
    if (not isinstance(writable, list) or not 1 <= len(writable) <= 8
            or len(set(writable)) != len(writable)):
        raise ValueError('Invalid writableFiles list')
    clean_writable = []
    for rel in writable:
        _safe_rel(rel, allow_tests=allow_w_tests)
        if rel in _FORBIDDEN_WRITABLE:
            raise ValueError('Forbidden writable file: ' + rel)
        clean_writable.append(rel)

    gate_label = 'Python unittest' if spec.get('kind') == 'python' else 'Cargo check/clippy/test'
    criteria = spec.get('acceptanceCriteria', [
        f"Update {', '.join(clean_writable)} per API.md using file tools only ({gate_label} runs externally)"
    ])
    if (not isinstance(criteria, list) or not criteria
            or not all(isinstance(c, str) and c.strip() for c in criteria)):
        raise ValueError('Invalid acceptanceCriteria')

    if spec.get('sourceRepo'):
        _load_sibling('specs').validate_source_repo(spec, config)
        blind = set((spec.get('acceptanceTests') or {}).keys())
        ctx = spec.get('contextFiles') or []
        if not isinstance(ctx, list) or len(ctx) > 9:
            raise ValueError('Invalid contextFiles list')
        for rel in ctx:
            _safe_rel(rel, allow_tests=True)
            if rel in blind or rel == 'API.md':
                raise ValueError('Forbidden contextFile: ' + rel)
        return {}, clean_writable, list(criteria)

    templates = spec.get('templateFiles')
    if (not isinstance(templates, dict) or 'Cargo.toml' not in templates
            or 'API.md' in templates):
        raise ValueError('Invalid cargo templateFiles')
    clean_templates = {}
    for rel, content in templates.items():
        if not isinstance(rel, str) or not isinstance(content, str) or '\0' in content:
            raise ValueError('Invalid template entry')
        if rel.startswith('tests/'):
            raise ValueError('Do not place acceptance tests in worker templateFiles')
        if rel != 'Cargo.toml':
            _safe_rel(rel)
        clean_templates[rel] = content
    return clean_templates, clean_writable, list(criteria)


def _init_source_repo_lab(lab, brief, env, cargo_spec, config):
    source_repo = _load_sibling('specs').validate_source_repo(cargo_spec, config)
    _, writable, _ = validate_cargo_spec(cargo_spec, config)
    clone_env = dict(env, GIT_ALLOW_PROTOCOL='file')
    flags = getattr(subprocess, 'CREATE_NO_WINDOW', 0)
    subprocess.run(['git', '-c', 'core.autocrlf=false', 'clone', '--quiet', '--no-hardlinks', str(source_repo), str(lab)],
                   env=clone_env, creationflags=flags, check=True,
                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    hooks = (lab / '.git' / 'disabled-hooks').as_posix()
    git = ['git', '-c', 'core.hooksPath=' + hooks, '-c', 'core.autocrlf=false',
           '-c', 'user.name=Local Writer', '-c', 'user.email=writer@localhost']
    base_commit = subprocess.check_output([*git, 'rev-parse', 'HEAD'], cwd=lab, env=env,
                                          creationflags=flags, text=True).strip()
    (lab.parent / 'source_base.json').write_text(
        json.dumps({'sourceRepo': str(source_repo), 'baseCommit': base_commit}), encoding='utf-8'
    )
    (lab / 'API.md').write_bytes(brief.encode('utf-8'))
    staged = ['API.md']
    seed_files = cargo_spec.get('seedFiles') or {}
    for rel, text in sorted(seed_files.items()):
        if rel in writable and isinstance(text, str):
            dest = lab / Path(*rel.split('/'))
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(text.encode('utf-8'))
            staged.append(rel)
    for args in (['config', '--local', 'core.hooksPath', hooks],
                 ['config', '--local', 'core.autocrlf', 'false'],
                 ['add', '-f', '--', *staged],
                 ['commit', '--allow-empty', '-m', 'Initial brief']):
        subprocess.run(git + args, creationflags=flags, cwd=lab, env=env, check=True,
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _repository(lab, brief, env, cargo_spec=None, config=None):
    if cargo_spec is not None and cargo_spec.get('sourceRepo'):
        _init_source_repo_lab(lab, brief, env, cargo_spec, config)
        return
    lab.mkdir()
    files = {'API.md': brief}
    if cargo_spec is not None:
        templates, _, _ = validate_cargo_spec(cargo_spec, config)
        files.update(templates)
    for rel, text in sorted(files.items()):
        dest = lab / Path(*rel.split('/'))
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(text.encode('utf-8'))
    hooks = (lab / '.git' / 'disabled-hooks').as_posix()
    git = ['git', '-c', 'core.hooksPath=' + hooks, '-c', 'core.autocrlf=false',
           '-c', 'user.name=Local Writer', '-c', 'user.email=writer@localhost']
    for args in (['init', '--template='],
                 ['config', '--local', 'core.hooksPath', hooks],
                 ['config', '--local', 'core.autocrlf', 'false'],
                 ['add', '--', *sorted(files.keys())],
                 ['commit', '-m', 'Initial brief']):
        subprocess.run(git + args, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
                       cwd=lab, env=env, check=True, stdin=subprocess.DEVNULL,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _resolve_context(lab, brief, cargo_spec, config):
    if cargo_spec is None:
        return (['API.md'], ['report.json'], ['Complete report.json per API.md'],
                brief + ' One isolated writer tool task, own report.json only. No recursion.')
    templates, writable_files, criteria = validate_cargo_spec(cargo_spec, config)
    if cargo_spec.get('sourceRepo'):
        candidates = ['API.md', *(cargo_spec.get('contextFiles') or []), *writable_files]
    else:
        candidates = ['API.md', *sorted(templates.keys())]
    context_files = []
    for rel in candidates:
        if rel not in context_files and (lab / Path(*rel.split('/'))).is_file():
            context_files.append(rel)
        if len(context_files) >= 10:
            break
    goal = (brief + ' One isolated writer tool task, own '
            + ', '.join(writable_files) + ' only. No recursion.')
    return context_files, writable_files, criteria, goal


def _pack_direct_dispatch(tool_fn, brief, context_files, writable_files, criteria):
    short_prompt = (
        f"Create or update ONLY {', '.join(writable_files)} per the attached API.md specification.\n"
        f"All required specification details are attached in Selected source excerpts below — "
        f"write {', '.join(writable_files)} directly in your first tool call without extra read-only "
        f"exploration turns, do NOT run shell/cargo/python test commands, and do NOT delegate.\n"
        f"Acceptance criteria: {'; '.join(criteria)}"
    )
    ordered = []
    for rel in ('API.md', *writable_files, *context_files):
        if rel in context_files and rel not in ordered:
            ordered.append(rel)
    cap = max(800, 5000 - len(short_prompt.encode('utf-8')))
    packed, used_bytes = [], 0
    for rel in ordered:
        trial = [*packed, rel]
        scan_res = tool_fn('axon_scan', files=trial)
        size = len(json.dumps(scan_res, ensure_ascii=False).encode('utf-8'))
        if not scan_res.get('truncated') and size <= cap:
            packed, used_bytes = trial, size
    if 'API.md' in packed:
        return short_prompt, packed
    header = short_prompt + '\n\nAPI.md excerpt (read API.md if truncated):\n'
    rem = max(400, 5250 - used_bytes - len(header.encode('utf-8')))
    clipped = brief.encode('utf-8')[:rem].decode('utf-8', errors='ignore')
    return header + clipped, packed


def _resolve_worker_routing(cargo_spec, config):
    spec = cargo_spec if isinstance(cargo_spec, dict) else {}
    cfg = config if isinstance(config, dict) else {}
    lock_raw = spec.get('lockWorkerModel', cfg.get('lockWorkerModel', False))
    lock_worker = bool(lock_raw)
    worker_model = spec.get('workerModel') or cfg.get('workerModel') or None
    if isinstance(worker_model, str):
        worker_model = worker_model.strip() or None
    else:
        worker_model = None
    raw_retries = spec.get('maxRetries', cfg.get('maxRetries', 1))
    try:
        max_retries = max(0, min(2, int(raw_retries)))
    except (TypeError, ValueError):
        max_retries = 1
    return lock_worker, worker_model, max_retries


def _plan(proc, lab, model, limit, brief, cargo_spec=None, config=None):
    sequence = 0

    def send(message):
        proc.stdin.write(json.dumps({'jsonrpc': '2.0', **message}) + '\n')
        proc.stdin.flush()

    def request(method, params):
        nonlocal sequence
        sequence += 1
        send({'id': sequence, 'method': method, 'params': params})
        for line in proc.stdout:
            reply = json.loads(line)
            if not isinstance(reply, dict) or reply.get('jsonrpc') != '2.0':
                raise RuntimeError('Invalid MCP message')
            if 'method' in reply:
                if 'id' in reply:
                    resp = {'id': reply['id']}
                    if reply['method'] == 'ping':
                        resp['result'] = {}
                    else:
                        resp['error'] = {'code': -32601, 'message': 'Method not found'}
                    send(resp)
                continue
            if reply.get('id') != sequence or 'error' in reply:
                raise RuntimeError('MCP request failed: ' + method)
            if not isinstance(reply.get('result'), dict):
                raise RuntimeError('Invalid MCP result: ' + method)
            return reply['result']
        raise RuntimeError('MCP closed before responding')

    def tool(name, **arguments):
        result = request('tools/call', {'name': name, 'arguments': arguments})
        if result.get('isError'):
            detail = ''
            try:
                detail = ': ' + str(result['content'][0]['text'])[:200]
            except (KeyError, IndexError, TypeError):
                pass
            raise RuntimeError('MCP tool failed: ' + name + detail)
        data = result.get('structuredContent')
        if data is None:
            try:
                data = json.loads(result['content'][0]['text'])
            except (KeyError, IndexError, TypeError, ValueError):
                raise RuntimeError('Invalid tool content: ' + name) from None
        if not isinstance(data, dict):
            raise RuntimeError('Expected object from ' + name)
        return data

    hello = request('initialize', {'protocolVersion': _VERSION, 'capabilities': {},
                                   'clientInfo': {'name': 'phase', 'version': '1'}})
    if hello.get('protocolVersion') != _VERSION:
        raise RuntimeError('Unsupported MCP protocol version')
    send({'method': 'notifications/initialized'})
    lock_worker, worker_model, max_retries = _resolve_worker_routing(cargo_spec, config)
    status = tool('axon_status')
    if status.get('readyForDispatch') is not True or (lock_worker and status.get('exactModelLock') is not True):
        raise RuntimeError('Dispatch readiness or exact model lock unavailable')

    context_files, writable_files, criteria, goal = _resolve_context(lab, brief, cargo_spec, config)
    if should_skip_planner(cargo_spec):
        prompt, packed_files = _pack_direct_dispatch(
            tool, brief, context_files, writable_files, criteria
        )
        direct_task = {
            'taskId': 'direct-writer', 'role': 'writer',
            'costTier': 'free_pool', 'maxRetries': max_retries,
            'files': packed_files, 'ownedFiles': writable_files, 'prompt': prompt,
        }
        if lock_worker or worker_model:
            direct_task['model'] = worker_model or model
        return tool(
            'axon_phase', maxCostTier='free_pool', maxRetries=max_retries, maxTotalTokens=limit,
            stopConditions=['Stop after updating ' + ', '.join(writable_files)],
            tasks=[direct_task],
        )
    tool('axon_scan', files=context_files)
    plan_args = {
        'mode': 'plan', 'maxCostTier': 'free_pool', 'maxRetries': max_retries,
        'maxTasks': 1, 'maxTotalTokens': limit, 'contextFiles': context_files,
        'writableFiles': writable_files, 'goal': goal, 'acceptanceCriteria': criteria,
        'plannerModel': model, 'lockWorkerModel': lock_worker,
    }
    if lock_worker or worker_model:
        plan_args['workerModel'] = worker_model or model
    return tool('axon_phase', **plan_args)


def run(folder, binary, model, limit, brief, cargo_spec=None, config=None):
    folder = folder.resolve()
    _load_sibling('gate').verify(binary, model)
    (folder / 'board').mkdir()
    lab = folder / 'lab'
    env = {key: os.environ[key] for key in ('PATH', 'SystemRoot', 'WINDIR', 'COMSPEC',
           'PATHEXT', 'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA', 'APPDATA', 'HOME')
           if key in os.environ}
    env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
               GIT_TERMINAL_PROMPT='0', GIT_ALLOW_PROTOCOL='')
    _repository(lab, brief, env, cargo_spec=cargo_spec, config=config)
    command = [str(binary.resolve()), 'mcp', '--allow-writer', '--workspace', str(lab),
               '--pool-port', '4771', '--board-dir', str(folder / 'board')]
    t0 = time.monotonic()
    with subprocess.Popen(command, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0), cwd=lab,
                          env=env, text=True, encoding='utf-8',
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as proc:
        try:
            result = _plan(proc, lab, model, limit, brief, cargo_spec=cargo_spec, config=config)
        finally:
            try:
                proc.stdin.close()
                proc.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                if proc.poll() is None:
                    proc.kill()
    result['dispatchElapsedMs'] = max(0, int(round((time.monotonic() - t0) * 1000)))
    tmp = tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=folder, delete=False)
    try:
        with tmp:
            json.dump(result, tmp, ensure_ascii=False, allow_nan=False)
        os.replace(tmp.name, folder / 'phase.json')
    except BaseException:
        os.unlink(tmp.name)
        raise
    return result
