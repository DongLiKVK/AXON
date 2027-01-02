"""Throttled offline Python unittest runner for real sub-repository gates."""

import errno
import importlib.util
import os
from pathlib import Path
import re
import subprocess
import sys
import time


_SAFE_REL = re.compile(r'[A-Za-z0-9_./-]{1,160}')
_SAFE_ENV = (
    'PATH', 'SystemRoot', 'WINDIR', 'COMSPEC', 'PATHEXT',
    'TEMP', 'TMP', 'USERPROFILE', 'LOCALAPPDATA', 'APPDATA',
    'HOMEDRIVE', 'HOMEPATH', 'HOME',
)


def _validate(args):
    if len(args) < 2 or args[0] not in ('unittest', 'pytest'):
        raise SystemExit('Only unittest or pytest mode is permitted in pyguard')
    mode = args[0]
    targets = []
    for item in args[1:]:
        if (not _SAFE_REL.fullmatch(item) or item.startswith(('/', '-'))
                or '..' in item.split('/')):
            raise SystemExit(f'Unsafe {mode} target: ' + str(item))
        if mode == 'unittest' and not item.endswith('.py'):
            raise SystemExit('Unsafe unittest target: ' + str(item))
        targets.append(item)
    return mode, targets


def _attach_windows_limits():
    if os.name != 'nt':
        return
    limit_path = Path(__file__).resolve().with_name('limit.py')
    spec = importlib.util.spec_from_file_location('limit', limit_path)
    if spec is None or spec.loader is None:
        raise RuntimeError('Missing limit.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.attach()


def _lock_and_run(lock_dir, repo, logfile, targets, mode='unittest'):
    env = {k: os.environ[k] for k in _SAFE_ENV if k in os.environ}
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    env['PYTHONUTF8'] = '1'
    py_paths = [str(repo)]
    if (repo / 'src').is_dir():
        py_paths.insert(0, str(repo / 'src'))
    env['PYTHONPATH'] = os.pathsep.join(py_paths)
    flags = getattr(subprocess, 'BELOW_NORMAL_PRIORITY_CLASS', 0) | getattr(
        subprocess, 'CREATE_NO_WINDOW', 0
    )
    if mode == 'pytest':
        cmd = [sys.executable, '-B', '-X', 'utf8', '-m', 'pytest', '-q', '--tb=short', *targets]
    else:
        cmd = [sys.executable, '-B', '-X', 'utf8', '-m', 'unittest', *targets]
    lock_file = Path(lock_dir) / 'pyguard.lock'
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    with lock_file.open('a+b') as lock:
        if os.name == 'nt':
            import msvcrt
            lock.seek(0)
            while True:
                try:
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                        raise
                    time.sleep(0.5)
        try:
            with open(logfile, 'ab') as out:
                return subprocess.run(
                    cmd, cwd=str(repo), env=env, creationflags=flags,
                    stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                    timeout=90,
                ).returncode
        finally:
            if os.name == 'nt':
                import msvcrt
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


def main(argv=None):
    raw = list(sys.argv[1:] if argv is None else argv)
    if len(raw) < 4:
        raise SystemExit('Usage: pyguard.py LOCK_DIR REPO LOGFILE (unittest|pytest) TESTS...')
    lock_dir, repo_str, logfile = raw[0], raw[1], raw[2]
    mode, targets = _validate(raw[3:])
    _attach_windows_limits()
    return _lock_and_run(lock_dir, Path(repo_str).resolve(), logfile, targets, mode=mode)


if __name__ == '__main__':
    sys.exit(main())
