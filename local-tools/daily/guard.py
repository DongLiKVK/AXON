import ctypes, errno, msvcrt, os, re, subprocess, sys, time


def validate(args):
    if not args or args[0] not in ('build', 'test', 'clippy', 'check', 'fmt'):
        raise SystemExit('Unsupported Cargo command')
    tokens = iter(args[1:])
    for arg in tokens:
        name, sep, value = arg.partition('=')
        short = re.fullmatch(r'-[vqrhVZ]*j(.*)', name)
        if short and short[1]:
            value, sep = arg[short.start(1):], True
        elif not short and name not in ('--jobs', '--config', '--test-threads'):
            continue
        if not sep:
            value = next(tokens, '')
        pattern = r'\s*build\.jobs\s*=\s*2\s*' if name == '--config' else '2'
        if not re.fullmatch(pattern, value):
            raise SystemExit('Only jobs and test thread limits of 2 are permitted')


def sample():
    idle, kernel, user = (ctypes.c_ulonglong() for _ in range(3))
    if not ctypes.windll.kernel32.GetSystemTimes(
            ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user)):
        raise ctypes.WinError()
    return idle.value, kernel.value + user.value


def main(lock_dir, repo, logfile, *args):
    validate(args)
    import importlib.util
    limit_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'limit.py')
    limit_spec = importlib.util.spec_from_file_location('limit', limit_path)
    limit_module = importlib.util.module_from_spec(limit_spec)
    limit_spec.loader.exec_module(limit_module)
    limit_module.attach()
    with open(os.path.join(lock_dir, 'cargo.lock'), 'a+b') as lock:
        lock.seek(0)
        while True:
            try:
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                break
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    raise
                time.sleep(2)
        try:
            while True:
                idle, total = sample()
                time.sleep(1)
                end_idle, end_total = sample()
                if 100 * (end_idle - idle) > 45 * (end_total - total):
                    break
            env = dict(os.environ, CARGO_BUILD_JOBS='2', RUST_TEST_THREADS='2',
                       CARGO_NET_OFFLINE='true')
            with open(logfile, 'ab') as log:
                return subprocess.run(['cargo', *args], cwd=repo, env=env,
                                      creationflags=subprocess.BELOW_NORMAL_PRIORITY_CLASS,
                                      stdout=log, stderr=subprocess.STDOUT).returncode
        finally:
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


if __name__ == '__main__':
    sys.exit(main(*sys.argv[1:]))
