"""Windows bridge: route.py TRUSTED_QUEUE_EXE MACHINE_DIR JOB."""

import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys


JOB = re.compile(r'daily-[0-9a-f]{32}')
DIGEST = re.compile(r'[0-9a-f]{64}')
ALIAS = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.-]*')
FIELDS = ('id', 'host', 'state', 'reason', 'seconds')

# Only full-matched job and digest tokens are substituted in this POSIX script.
AUTHORIZE = r'''set -eu
cd "$HOME/work/native1133"
expected='@HASH@'
permit='allow/@JOB@'
sum=$(sha256sum < files.sha256)
[ "${sum%% *}" = "$expected" ] || exit 1
[ -d allow ] && [ ! -L allow ] || exit 1
if [ ! -e "$permit" ] && [ ! -L "$permit" ]; then
    (set -C; printf '%s\n' "$expected" > "$permit") && exit 0
fi
[ -f "$permit" ] && [ ! -L "$permit" ] || exit 1
printf '%s\n' "$expected" | cmp -s - "$permit" ||
    printf '%s' "$expected" | cmp -s - "$permit"
'''


def machine_state(directory, job):
    found = []
    for state in ('queued', 'passed', 'failed'):
        marker = directory / (job + '.' + state)
        try:
            marker.stat()
        except FileNotFoundError:
            continue
        if not marker.is_file():
            raise ValueError('invalid state marker')
        found.append(state)
    if len(found) > 1:
        raise ValueError('conflicting state markers')
    return found[0] if found else None


def parse_receipt(output, job):
    try:
        data = json.loads(output)
        if not isinstance(data, dict) or data.get('id') != job:
            return None
        if not all(isinstance(data.get(k), str) for k in ('host', 'state', 'reason')):
            return None
        seconds = data.get('seconds')
        if type(seconds) not in (float, int) or seconds < 0 or not math.isfinite(seconds):
            return None
        return {key: data[key] for key in FIELDS}
    except (ValueError, OverflowError, RecursionError):
        return None


def queue(exe, directory, action, job):
    result = subprocess.run([exe, directory, action, job], creationflags=subprocess.CREATE_NO_WINDOW, shell=False,
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, check=False)
    return result.returncode, parse_receipt(result.stdout, job)


def authorize(alias, digest, job):
    command = AUTHORIZE.replace('@HASH@', digest).replace('@JOB@', job)
    result = subprocess.run(
        ['ssh.exe', '-o', 'StrictHostKeyChecking=yes', '-o', 'BatchMode=yes',
         '-o', 'ConnectTimeout=5', alias, command],
        creationflags=subprocess.CREATE_NO_WINDOW, shell=False, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL, check=False)
    return result.returncode == 0


def route(args):
    job = args[2] if len(args) == 3 and JOB.fullmatch(args[2]) else ''
    alias = os.environ.get('SYNOE_LAB_ALIAS', '')
    digest = os.environ.get('SYNOE_LAB_HASH', '')
    if not ALIAS.fullmatch(alias):
        alias = ''

    def receipt(state, reason):
        return dict(id=job, host=alias, state=state, reason=reason, seconds=0)

    if not job or not alias or not DIGEST.fullmatch(digest):
        return receipt('error', 'invalid input'), 1
    exe, machine, _ = args
    # The caller supplies the trusted binary. Never search PATH for the queue.
    binary = Path(exe)
    directory = Path(machine)
    if (not binary.is_absolute() or binary.suffix.lower() != '.exe'
            or not binary.is_file() or not machine.strip() or not directory.is_dir()):
        return receipt('error', 'invalid path'), 1

    state = machine_state(directory, job)
    if state in ('passed', 'failed'):
        return receipt(state, 'existing result'), int(state != 'passed')

    last = None
    if state is None:
        code, last = queue(exe, machine, 'enqueue', job)
        state = machine_state(directory, job)
        if code or state != 'queued' or (last and last['state'] in ('error', 'failed')):
            return last or receipt(state or 'error', 'enqueue failed'), 1

    # Reauthorize on resume: the queued marker does not prove a previous SSH
    # attempt completed. Only the Rust queue may change local job state.
    try:
        authorized = authorize(alias, digest, job)
    except OSError:
        authorized = False
    if not authorized:
        return last or receipt('queued', 'authorization failed'), 1

    state = machine_state(directory, job)
    if state != 'queued':
        return receipt(state or 'error', 'queue state changed'), int(state != 'passed')
    try:
        code, result = queue(exe, machine, 'tick', job)
    except OSError:
        return last or receipt('queued', 'tick failed'), 1
    state = machine_state(directory, job)
    if result is None:
        result = receipt(state or 'error', 'tick failed' if code else 'queue state')
    passed = code == 0 and state == 'passed' and result['state'] == 'passed'
    return result, int(not passed)


def main():
    try:
        result, status = route(sys.argv[1:])
    except (OSError, ValueError, subprocess.SubprocessError):
        job = sys.argv[3] if len(sys.argv) == 4 and JOB.fullmatch(sys.argv[3]) else ''
        result = dict(id=job, host='', state='error', reason='queue unavailable', seconds=0)
        status = 1
    print(json.dumps(result, allow_nan=False, separators=(',', ':')))
    return status


if __name__ == '__main__':
    sys.exit(main())
