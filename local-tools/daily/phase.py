"""Private Windows host adapter for one local MCP planning session."""

import json
import os
import subprocess
import tempfile


_VERSION = '2024-11-05'


def _repository(lab, brief, env):
    lab.mkdir()
    (lab / 'API.md').write_bytes(brief.encode('utf-8'))
    hooks = (lab / '.git' / 'disabled-hooks').as_posix()
    git = ['git', '-c', 'core.hooksPath=' + hooks, '-c', 'core.autocrlf=false',
           '-c', 'user.name=Local Writer', '-c', 'user.email=writer@localhost']
    for args in (['init', '--template='], ['config', '--local', 'core.hooksPath', hooks],
                 ['add', '--', 'API.md'], ['commit', '-m', 'Initial brief']):
        subprocess.run(git + args, creationflags=subprocess.CREATE_NO_WINDOW, cwd=lab, env=env, check=True,
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL)


def _plan(proc, model, limit, brief):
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
    tool('axon_scan', files=['API.md'])
    return tool('axon_phase', mode='plan', maxCostTier='free_pool', maxRetries=0,
                maxTasks=1, maxTotalTokens=limit, contextFiles=['API.md'],
                writableFiles=['report.json'],
                goal=brief + ' One isolated writer tool task, own report.json only. No recursion.',
                acceptanceCriteria=['Complete report.json per API.md'],
                plannerModel=model, workerModel=model, lockWorkerModel=True)


def run(folder, binary, model, limit, brief):
    folder = folder.resolve()
    import importlib.util
    gate_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'gate.py')
    spec = importlib.util.spec_from_file_location('gate', gate_path)
    if spec is None or spec.loader is None:
        raise ImportError(gate_path)
    gate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gate)
    gate.verify(binary,model)
    (folder / 'board').mkdir()
    lab = folder / 'lab'
    env = {key: os.environ[key] for key in ('PATH', 'SystemRoot', 'WINDIR', 'COMSPEC',
           'PATHEXT', 'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA', 'APPDATA') if key in os.environ}
    env.update(GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL=os.devnull,
               GIT_TERMINAL_PROMPT='0', GIT_ALLOW_PROTOCOL='')
    _repository(lab, brief, env)
    command = [str(binary.resolve()), 'mcp', '--allow-writer', '--workspace', str(lab),
               '--pool-port', '4771', '--board-dir', str(folder / 'board')]
    with subprocess.Popen(command, creationflags=subprocess.CREATE_NO_WINDOW, cwd=lab, env=env, text=True, encoding='utf-8',
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as proc:
        try:
            result = _plan(proc, model, limit, brief)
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
