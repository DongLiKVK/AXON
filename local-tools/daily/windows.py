"""Run a desktop check through the sibling guard."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import uuid


COMMON = ['--locked', '--offline', '-p', 'soma-desktop']
PROFILES = {
    'test': ['test', *COMMON, '--', '--test-threads=2'],
    'lint': ['clippy', *COMMON, '--all-targets', '--', '-D', 'warnings'],
    'release': ['build', *COMMON, '--release'],
}


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument('profile', choices=PROFILES)
    args = parser.parse_args()
    if len(sys.argv) != 2:  # argparse otherwise accepts an extra '--' separator.
        parser.error('expected exactly one profile')

    base = Path(__file__).resolve().parent
    try:
        config = json.loads((base / 'config.json').read_text(encoding='utf-8'))
    except (OSError, ValueError) as exc:
        parser.error(f'Cannot read config.json: {exc}')

    for key in ('locks', 'soma'):
        value = config.get(key) if isinstance(config, dict) else None
        if not isinstance(value, str) or not Path(value).is_absolute():
            parser.error(f'config.json: {key} must be an absolute path')

    logfile = Path(config['locks']) / f'{args.profile}-{uuid.uuid4().hex}.log'
    print(logfile, flush=True)
    command = [
        sys.executable, '-IB', str(base / 'guard.py'), config['locks'],
        config['soma'], str(logfile), *PROFILES[args.profile],
    ]
    return subprocess.run(command, shell=False).returncode


if __name__ == '__main__':
    sys.exit(main())
