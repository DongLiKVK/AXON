import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time


def main():
    if len(sys.argv) != 2 or not re.fullmatch(r"daily-[0-9a-f]{32}", sys.argv[1]):
        raise SystemExit("Expected one job: daily- followed by 32 lowercase hex digits")
    job = sys.argv[1]
    root = Path(__file__).resolve().parent
    config = json.loads((root / "config.json").read_text(encoding="utf-8"))
    machine = config["machineDir"]
    env = os.environ.copy()
    env.update(SYNOE_LAB_ALIAS=config["alias"], SYNOE_LAB_HASH=config["manifest"])
    command = [sys.executable, "-IB", str(root / "route.py"),
               str(root / "queue.exe"), machine, job]
    marker = Path(machine) / f"{job}.queued"
    while True:
        result = subprocess.run(command, env=env, shell=False)
        if not marker.is_file():
            return result.returncode
        time.sleep(60)
        if not marker.is_file():
            return result.returncode


if __name__ == "__main__":
    sys.exit(main())
