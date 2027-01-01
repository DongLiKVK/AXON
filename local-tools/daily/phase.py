"""Private Windows host adapter for one local MCP planning session."""

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile


_VERSION = '2024-11-05'
_REL_PART = re.compile(r'[A-Za-z0-9_.-]{1,80}')
_FORBIDDEN_WRITABLE = frozenset({'Cargo.toml', 'Cargo.lock', 'API.md', 'build.rs'})


def _safe_rel(rel):
    if (not isinstance(rel, str) or not rel or '\\' in rel or ':' in rel
            or rel.startswith('/') or rel.endswith('/')):
        raise ValueError('Unsafe relative path')
    parts = rel.split('/')
    for part in parts:
        if (not _REL_PART.fullmatch(part) or part in ('.', '..')
                or part.endswith(('.', ' '))):
            raise ValueError('Invalid path segment')
    if parts[0] in ('.git', '.cargo', 'tests', 'target'):
        raise ValueError('Protected directory in relative path')
    return rel


def validate_cargo_spec(spec):
    if not isinstance(spec, dict):
        raise ValueError('Missing cargo specification')
    templates = spec.get('templateFiles')
    if (not isinstance(templates, dict) or 'Cargo.toml' not in templates
            or 'API.md' in templates):
        raise ValueError('Invalid cargo templateFiles')
    clean_templates = {}
    for rel, content in templates.items():
        if not isinstance(rel, str) or not isinstance(content, str) or '\0' in content:
            raise ValueError('Invalid template entry')
        if rel != 'Cargo.toml' and not rel.startswith('tests/'):
            _safe_rel(rel)
        elif rel.startswith('tests/'):
            raise ValueError('Do not place acceptance tests in worker templateFiles')
        clean_templates[rel] = content
    writable = spec.get('writableFiles')
    if (not isinstance(writable, list) or not 1 <= len(writable) <= 8
            or len(set(writable)) != len(writable)):
        raise ValueError('Invalid writableFiles list')
    clean_writable = []
    for rel in writable:
        _safe_rel(rel)
        if rel in _FORBIDDEN_WRITABLE:
            raise ValueError('Forbidden writable file: ' + rel)
        clean_writable.append(rel)
    criteria = spec.get('acceptanceCriteria', [
        'Update ' + ', '.join(clean_writable)
        + ' per API.md using file tools only (Cargo check/clippy/test runs externally)'
    ])
    if (not isinstance(criteria, list) or not criteria
            or not all(isinstance(c, str) and c.strip() for c in criteria)):
        raise ValueError('Invalid acceptanceCriteria')
    return clean_templates, clean_writable, list(criteria)


def _repository(lab, brief, env, cargo_spec=None):
    lab.mkdir()
    files = {'API.md': brief}
    if cargo_spec is not None:
        templates, _, _ = validate_cargo_spec(cargo_spec)
        files.update(templates)
    for rel, text in sorted(files.items()):
        dest = lab / Path(*rel.split('/'))
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(text.encode('utf-8'))
    hooks = (lab / '.git' / 'disabled-hooks').as_posix()
    git = ['git', '-c', 'core.hooksPath=' + hooks, '-c', 'core.autocrlf=false',
           '-c', 'user.name=Local Writer', '-c', 'user.email=writer@localhost']
    add_paths = sorted(files.keys())
    for args in (['init', '--template='],
                 ['config', '--local', 'core.hooksPath', hooks],
                 ['config', '--local', 'core.autocrlf', 'false'],
                 ['add', '--', *add_paths],
                 ['commit', '-m', 'Initial brief']):
        subprocess.run(git + args, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0),
                       cwd=lab, env=env, check=True, stdin=subprocess.DEVNULL,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _plan(proc, model, limit, brief, cargo_spec=None):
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
                    response = {'id': reply['id']}
                    if reply['method'] == 'ping':
                        response['result'] = {}
                    else:
                        response['error'] = {'code': -32601, 'message': 'Method not found'}
                    send(response)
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
            raise RuntimeError('MCP tool failed: ' + name)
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
    status = tool('axon_status')
    if status.get('readyForDispatch') is not True or status.get('exactModelLock') is not True:
        raise RuntimeError('Dispatch readiness or exact model lock unavailable')
    if cargo_spec is None:
        context_files = ['API.md']
        writable_files = ['report.json']
        criteria = ['Complete report.json per API.md']
        goal = brief + ' One isolated writer tool task, own report.json only. No recursion.'
    else:
        templates, writable_files, criteria = validate_cargo_spec(cargo_spec)
        context_files = ['API.md', *sorted(templates.keys())]
        goal = (brief + ' One isolated writer tool task, own '
                + ', '.join(writable_files) + ' only. No recursion.')
    tool('axon_scan', files=context_files)
    return tool('axon_phase', mode='plan', maxCostTier='free_pool', maxRetries=0,
                maxTasks=1, maxTotalTokens=limit, contextFiles=context_files,
                writableFiles=writable_files, goal=goal, acceptanceCriteria=criteria,
                plannerModel=model, workerModel=model, lockWorkerModel=True)


def run(folder, binary, model, limit, brief, cargo_spec=None):
    folder = folder.resolve()
    import importlib.util
    gate_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'gate.py')
    spec = importlib.util.spec_from_file_location('gate', gate_path)
    if spec is None or spec.loader is None:
        raise ImportError(gate_path)
    gate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gate)
    gate.verify(binary, model)
    (folder / 'board').mkdir()
    lab = folder / 'lab'
    env = {key: os.environ[key] for key in ('PATH', 'SystemRoot', 'WINDIR', 'COMSPEC',
           'PATHEXT', 'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA', 'APPDATA') if key in os.environ}
    env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
               GIT_TERMINAL_PROMPT='0', GIT_ALLOW_PROTOCOL='')
    _repository(lab, brief, env, cargo_spec=cargo_spec)
    command = [str(binary.resolve()), 'mcp', '--allow-writer', '--workspace', str(lab),
               '--pool-port', '4771', '--board-dir', str(folder / 'board')]
    with subprocess.Popen(command, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0), cwd=lab,
                          env=env, text=True, encoding='utf-8',
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as proc:
        try:
            result = _plan(proc, model, limit, brief, cargo_spec=cargo_spec)
        finally:
            try:
                proc.stdin.close()
                proc.wait(timeout=5)
            except (OSError, subprocess.TimeoutExpired):
                if proc.poll() is None:
                    proc.kill()

    tmp = tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=folder, delete=False)
    try:
        with tmp:
            json.dump(result, tmp, ensure_ascii=False, allow_nan=False)
        os.replace(tmp.name, folder / 'phase.json')
    except BaseException:
        os.unlink(tmp.name)
        raise
    return result
