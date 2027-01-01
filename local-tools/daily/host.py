import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import uuid


HERE = Path(__file__).resolve().parent
NAME = re.compile(r's-([A-Za-z0-9_-]{1,100})--([0-9a-f-]{36})\.json')
SPEC = re.compile(r'[A-Za-z0-9_-]{1,64}')


def sibling(name):
    spec = importlib.util.spec_from_file_location(name, HERE / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def invalid_constant(value):
    raise ValueError


def load(path):
    return json.loads(path.read_text(encoding='utf-8'), object_pairs_hook=unique_object,
                      parse_constant=invalid_constant)


def save(path, value):
    data = json.dumps(value, allow_nan=False, separators=(',', ':'))
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                     delete=False) as stream:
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


def request(path):
    match = NAME.fullmatch(path.name)
    if not match or path.is_symlink() or not path.is_file():
        return None
    session, ident = match.groups()
    uid = uuid.UUID(ident)
    if str(uid) != ident:
        return None
    req = load(path)
    if not isinstance(req, dict):
        return None
    if req == {'session': session, 'id': ident, 'action': 'contract-check'}:
        return req, 'daily-' + uid.hex
    if (req.get('session') == session and req.get('id') == ident
            and req.get('action') == 'cargo-check'
            and set(req.keys()) <= {'session', 'id', 'action', 'spec'}):
        if 'spec' in req and (not isinstance(req['spec'], str)
                              or not SPEC.fullmatch(req['spec'])):
            return None
        return req, 'daily-' + uid.hex
    return None


def publish(root, session, ident, stage, job, detail):
    path = root / 'events' / ('s-' + session + '.json')
    try:
        events = load(path)
    except FileNotFoundError:
        events = []
    if not isinstance(events, list) or any(e['session'] != session for e in events):
        raise ValueError
    event = dict(session=session, id=ident, stage=stage, job=job, detail=detail)
    if events and all(events[-1].get(k) == v for k, v in event.items()):
        return
    event['seq'] = events[-1]['seq'] + 1 if events else 1
    events.append(event)
    save(path, events)


def route(config, task, req=None):
    if config.get('localOnly') is True and not config.get('alias'):
        return True
    if (isinstance(req, dict) and req.get('action') == 'cargo-check'
            and config.get('remoteCargoRoute') is not True):
        return True
    env = os.environ.copy()
    env.update(SYNOE_LAB_ALIAS=config['alias'], SYNOE_LAB_HASH=config['manifest'])
    result = subprocess.run([sys.executable, '-I', str(HERE / 'route.py'),
                             str(HERE / 'queue.exe'), config['machineDir'], task],
                            env=env, cwd=HERE, stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return result.returncode == 0


def valid_binary(config):
    binary = HERE / config['binary']
    digest = hashlib.sha256()
    with binary.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest() == config['sha256'].lower()


def process(root, req, task, config, phase, verify, drive):
    completed = root / 'completed' / (task + '.json')
    if completed.exists():
        return
    session, ident = req['session'], req['id']
    path = root / 'host-state' / (task + '.json')
    try:
        state = load(path)
    except FileNotFoundError:
        state = dict(session=session, stage='new')
    if state['session'] != session:
        return

    def emit(stage, job, detail):
        publish(root, session, ident, stage, job or task, detail)

    def transition(stage):
        emit(stage, task, '')
        state['stage'] = stage
        save(path, state)

    if state['stage'] == 'new':
        transition('queued')
    if state['stage'] == 'queued':
        if time.time() < state.get('retry', 0):
            return
        state['retry'] = time.time() + 30
        save(path, state)
        passed = False
        try:
            passed = route(config, task, req)
        finally:
            if not passed:
                state['retry'] = time.time() + 30
                save(path, state)
        if not passed:
            return
        state['stage'] = 'routed'
        save(path, state)
    if state['stage'] == 'routed':
        transition('remote')
    if state['stage'] not in ('remote', 'planning') or not valid_binary(config):
        return
    if state['stage'] == 'remote':
        transition('planning')
    status = drive.advance(root, req, config, phase, verify, emit)
    if status in ('done', 'manual'):
        save(completed, dict(session=session, id=ident, task=task, status=status))


def poll(root, config, phase, verify, drive):
    seen = set()
    for path in sorted((root / 'inbox').iterdir()):
        if (root / 'stop').exists():
            break
        try:
            parsed = request(path)
            if parsed is None:
                continue
            req, task = parsed
            if task not in seen:
                seen.add(task)
                process(root, req, task, config, phase, verify, drive)
        except Exception:
            continue


def main():
    import msvcrt

    if len(sys.argv) != 2:
        return 2
    root = Path(sys.argv[1]).resolve()
    root.mkdir(parents=True, exist_ok=True)
    with (root / 'host.lock').open('a+b') as lock:
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        config = load(HERE / 'config.json')
        phase, verify, drive = (sibling(name) for name in ('phase', 'verify', 'drive'))
        (root / 'inbox').mkdir(exist_ok=True)
        while not (root / 'stop').exists():
            try:
                save(root / 'heartbeat', time.time())
                poll(root, config, phase, verify, drive)
            except Exception:
                pass
            time.sleep(2)
    return 0


if __name__ == '__main__':
    try:
        code = main()
    except BaseException:
        code = 1
    sys.exit(code)
