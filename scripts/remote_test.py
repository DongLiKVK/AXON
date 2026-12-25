#!/usr/bin/env python3
"""Sync the local Axon workspace to the `axon-lab` Linux VM and run tests/checks."""

from __future__ import annotations

import argparse
import io
import json
import os
import posixpath
import re
import shlex
import subprocess
import sys
import tarfile
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Iterable

DEFAULT_HOSTS = ("axon-lab-lan", "axon-lab")
REMOTE_REPO_BARE = "/home/axon/work/axon-rs.git"
REMOTE_WORK_DIR = "/home/axon/work/axon-rs"
REMOTE_TARGET_ROOT = "/home/axon/cache/target-root"
REMOTE_TARGET_CF = "/home/axon/cache/target-cf"
REMOTE_TARGET_KANI = "/home/axon/cache/target-kani"
REMOTE_LOGS_DIR = "/home/axon/logs"
REMOTE_SCCACHE_DIR = "/home/axon/.cache/sccache"

WINDOWS_SSH_EXE = Path("C:/Windows/System32/OpenSSH/ssh.exe")
SSH_EXE = str(WINDOWS_SSH_EXE) if WINDOWS_SSH_EXE.exists() else "ssh"

BLOCKED_SEGMENTS = frozenset(
    {".git", "target", ".local", ".axon-worktrees", "node_modules", "__pycache__"}
)
BLOCKED_SUFFIXES = (".key", ".pem")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
NODE_TEST_FILES = (
    "scripts/evolution/select.test.mjs",
    "scripts/evolution/archive.test.mjs",
    "scripts/evolution/funnel.test.mjs",
    "scripts/evolution/run-cycle.test.mjs",
    "scripts/self-repair/trial.test.mjs",
    "scripts/cost-audit/audit.test.mjs",
    "scripts/first-run/start.test.mjs",
    "scripts/first-run/package-candidate.test.mjs",
)

DISK_GUARD_SH = r"""
check_disk_guard() {
  local avail_gb
  avail_gb=$(df -BG --output=avail / | tail -n 1 | tr -dc '0-9')
  if [ "${avail_gb:-0}" -lt 25 ]; then
    echo "[disk-guard] low free space (${avail_gb}G < 25G); pruning old logs & incremental"
    find /home/axon/logs -type f -mtime +7 -delete 2>/dev/null || true
    rm -rf /home/axon/cache/target-root/debug/incremental 2>/dev/null || true
    avail_gb=$(df -BG --output=avail / | tail -n 1 | tr -dc '0-9')
  fi
  if [ "${avail_gb:-0}" -lt 18 ]; then
    echo "[disk-guard] WARNING very low free space (${avail_gb}G < 18G); clearing target-cf"
    rm -rf /home/axon/cache/target-cf 2>/dev/null || true
    mkdir -p /home/axon/cache/target-cf
    avail_gb=$(df -BG --output=avail / | tail -n 1 | tr -dc '0-9')
  fi
  if [ "${avail_gb:-0}" -lt 10 ]; then
    echo "[disk-guard] ABORT free space (${avail_gb}G < 10G)" >&2
    exit 28
  fi
  echo "[disk-guard] ok (${avail_gb}G free on /)"
}
"""


def configure_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass


def find_repo_root() -> Path:
    fallback = Path(__file__).resolve().parent.parent
    try:
        res = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            cwd=str(fallback),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=True,
        )
        top = res.stdout.strip()
        if top:
            return Path(top)
    except Exception:
        pass
    return fallback


def git_ssh_command() -> str:
    return f"{SSH_EXE.replace(os.sep, '/')} -o BatchMode=yes"


def run_git(
    repo_root: Path,
    args: Iterable[str],
    *,
    binary: bool = False,
    check: bool = True,
) -> subprocess.CompletedProcess:
    cmd = ["git", "-c", f"core.sshCommand={git_ssh_command()}", *args]
    return subprocess.run(
        cmd,
        cwd=str(repo_root),
        capture_output=True,
        text=not binary,
        encoding=None if binary else "utf-8",
        errors=None if binary else "replace",
        check=check,
    )


def run_ssh(
    host: str,
    remote_cmd: str,
    *,
    input_bytes: bytes | None = None,
    capture: bool = True,
    check: bool = False,
    connect_timeout: int = 5,
) -> subprocess.CompletedProcess:
    cmd = [
        SSH_EXE,
        "-o",
        "BatchMode=yes",
        "-o",
        f"ConnectTimeout={connect_timeout}",
        host,
        remote_cmd,
    ]
    if capture:
        return subprocess.run(
            cmd,
            input=input_bytes,
            capture_output=True,
            check=check,
        )
    return subprocess.run(cmd, input=input_bytes, check=check)


def select_host(requested: str) -> str:
    if requested and requested != "auto":
        return requested
    for candidate in DEFAULT_HOSTS:
        try:
            res = run_ssh(candidate, "true", capture=True, check=False, connect_timeout=2)
            if res.returncode == 0:
                return candidate
        except OSError:
            continue
    raise RuntimeError(f"Unable to reach any remote host ({', '.join(DEFAULT_HOSTS)})")


def normalize_relpath(raw: str) -> str:
    path = raw.replace("\\", "/")
    while path.startswith("./"):
        path = path[2:]
    return path


def is_allowed_relpath(raw: str) -> bool:
    rel = normalize_relpath(raw)
    if not rel:
        return False
    if rel.startswith("/") or re.match(r"^[A-Za-z]:", rel):
        return False
    norm = posixpath.normpath(rel)
    if norm in ("", ".") or norm.startswith("../") or norm == "..":
        return False
    parts = norm.split("/")
    for part in parts:
        if part in BLOCKED_SEGMENTS or part == "..":
            return False
    name = parts[-1].lower()
    if name == ".env" or name.startswith(".env."):
        return False
    if name.endswith(BLOCKED_SUFFIXES):
        return False
    return True


def parse_nul_paths(data: bytes) -> list[str]:
    if not data:
        return []
    return [chunk.decode("utf-8", errors="surrogateescape") for chunk in data.split(b"\0") if chunk]


def collect_dirty_changes(repo_root: Path) -> tuple[list[str], list[str], list[str]]:
    modified_raw: set[str] = set()
    deleted_raw: set[str] = set()

    for args in (
        ["diff", "-z", "--name-only", "--diff-filter=ACMRTUXB", "HEAD"],
        ["diff", "-z", "--cached", "--name-only", "--diff-filter=ACMRTUXB", "HEAD"],
        ["ls-files", "-z", "--others", "--exclude-standard"],
    ):
        res = run_git(repo_root, args, binary=True)
        modified_raw.update(parse_nul_paths(res.stdout))

    for args in (
        ["diff", "-z", "--name-only", "--diff-filter=D", "HEAD"],
        ["diff", "-z", "--cached", "--name-only", "--diff-filter=D", "HEAD"],
    ):
        res = run_git(repo_root, args, binary=True)
        deleted_raw.update(parse_nul_paths(res.stdout))

    overlay: set[str] = set()
    deletes: set[str] = set()
    skipped: set[str] = set()

    for raw in sorted(modified_raw):
        rel = normalize_relpath(raw)
        if not is_allowed_relpath(rel):
            skipped.add(rel)
            continue
        local_path = repo_root / Path(*rel.split("/"))
        if local_path.is_symlink():
            skipped.add(rel)
            continue
        if local_path.is_file():
            overlay.add(rel)
        elif rel in deleted_raw:
            deletes.add(rel)

    for raw in sorted(deleted_raw):
        rel = normalize_relpath(raw)
        if not is_allowed_relpath(rel):
            skipped.add(rel)
            continue
        if rel not in overlay:
            deletes.add(rel)

    return sorted(overlay), sorted(deletes), sorted(skipped)


def stream_overlay_tar(repo_root: Path, host: str, relpaths: list[str]) -> None:
    cmd = [
        SSH_EXE,
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=5",
        host,
        f"tar -xf - -C {shlex.quote(REMOTE_WORK_DIR)}",
    ]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stderr=subprocess.PIPE)
    assert proc.stdin is not None
    try:
        with tarfile.open(fileobj=proc.stdin, mode="w|") as tf:
            for rel in relpaths:
                local_path = repo_root / Path(*rel.split("/"))
                st = local_path.stat()
                info = tarfile.TarInfo(name=rel)
                info.size = st.st_size
                info.mtime = int(st.st_mtime)
                info.mode = 0o755 if (st.st_mode & 0o111) else 0o644
                with local_path.open("rb") as fh:
                    tf.addfile(info, fh)
    finally:
        proc.stdin.close()
    stderr = proc.stderr.read().decode("utf-8", errors="replace") if proc.stderr else ""
    rc = proc.wait()
    if rc != 0:
        raise RuntimeError(f"tar overlay failed (exit {rc}): {stderr.strip()}")


def remove_remote_deleted(host: str, relpaths: list[str]) -> None:
    remote_py = (
        "import json, os, sys; "
        f"root = os.path.realpath({REMOTE_WORK_DIR!r}); "
        "items = json.load(sys.stdin); "
        "[os.unlink(p) for rel in items "
        "for p in [os.path.realpath(os.path.join(root, rel))] "
        "if p.startswith(root + os.sep) and (os.path.isfile(p) or os.path.islink(p))]"
    )
    payload = json.dumps(relpaths).encode("utf-8")
    res = run_ssh(host, f"python3 -c {shlex.quote(remote_py)}", input_bytes=payload)
    if res.returncode != 0:
        err = res.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"remote delete cleanup failed (exit {res.returncode}): {err}")


def sync_to_remote(repo_root: Path, host: str) -> dict:
    t0 = time.monotonic()
    local_head = run_git(repo_root, ["rev-parse", "HEAD"]).stdout.strip()

    remote_head_res = run_ssh(
        host,
        f"git --git-dir={shlex.quote(REMOTE_REPO_BARE)} rev-parse --verify refs/heads/sync-head 2>/dev/null || true",
    )
    if remote_head_res.returncode != 0:
        err = remote_head_res.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"failed to query remote HEAD: {err}")
    remote_head = remote_head_res.stdout.decode("utf-8", errors="replace").strip()

    pushed = False
    if remote_head != local_head:
        push_url = f"ssh://{host}{REMOTE_REPO_BARE}"
        res = run_git(
            repo_root,
            ["push", "--force", "--quiet", push_url, "HEAD:refs/heads/sync-head"],
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError(f"git push failed (exit {res.returncode}): {res.stderr.strip()}")
        pushed = True

    reset_sh = "\n".join(
        [
            "set -euo pipefail",
            f"mkdir -p {shlex.quote(REMOTE_LOGS_DIR)} {shlex.quote(REMOTE_TARGET_ROOT)} {shlex.quote(REMOTE_TARGET_CF)} {shlex.quote(REMOTE_SCCACHE_DIR)}",
            f"if [ ! -d {shlex.quote(REMOTE_WORK_DIR + '/.git')} ]; then",
            f"  rm -rf {shlex.quote(REMOTE_WORK_DIR)}",
            f"  git clone --quiet {shlex.quote(REMOTE_REPO_BARE)} {shlex.quote(REMOTE_WORK_DIR)}",
            "fi",
            f"cd {shlex.quote(REMOTE_WORK_DIR)}",
            "git fetch --quiet origin sync-head",
            "git reset --hard --quiet origin/sync-head",
            "git clean -fd --quiet",
        ]
    )
    reset_res = run_ssh(host, "bash -s", input_bytes=reset_sh.encode("utf-8"))
    if reset_res.returncode != 0:
        err = reset_res.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"remote checkout sync failed (exit {reset_res.returncode}): {err}")

    overlay, deletes, skipped = collect_dirty_changes(repo_root)
    if overlay:
        stream_overlay_tar(repo_root, host, overlay)
    if deletes:
        remove_remote_deleted(host, deletes)

    elapsed = time.monotonic() - t0
    info = {
        "host": host,
        "head": local_head[:10],
        "pushed": pushed,
        "dirty_count": len(overlay),
        "deleted_count": len(deletes),
        "skipped_count": len(skipped),
        "sync_s": round(elapsed, 2),
    }
    skip_note = f", skipped={len(skipped)}" if skipped else ""
    print(
        f"[sync] host={host} head={info['head']} pushed={'yes' if pushed else 'no'} "
        f"dirty={len(overlay)} deleted={len(deletes)}{skip_note} elapsed={info['sync_s']:.2f}s",
        flush=True,
    )
    if skipped:
        print(f"[sync] skipped filtered paths: {', '.join(skipped[:8])}", flush=True)
    return info


def build_body_commands(args: argparse.Namespace) -> list[str]:
    mode = args.mode
    if mode == "crate":
        if not args.package:
            raise ValueError("--mode crate requires at least one -p/--package")
        pkg_args = " ".join(f"-p {shlex.quote(p)}" for p in args.package)
        extra = ""
        if args.lib:
            extra += " --lib"
        if args.test:
            extra += f" --test {shlex.quote(args.test)}"
        if args.no_nextest:
            cmd = f"cargo test --locked {pkg_args}{extra}"
        else:
            cmd = f"cargo nextest run --locked {pkg_args}{extra}"
        return [f"export CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_ROOT)}", cmd]

    if mode == "core":
        runner = "cargo test --locked" if args.no_nextest else "cargo nextest run --locked"
        return [
            f"export CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_ROOT)}",
            f"{runner} -p axon-core -p axon-security -p axon-router -p axon-provider",
            "cargo test --locked -p axon-store --test protocol_model_check -- --nocapture",
        ]

    if mode == "linux":
        runner = "cargo test --locked" if args.no_nextest else "cargo nextest run --locked"
        return [
            f"export CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_ROOT)}",
            'echo "=== LINUX PHASE 1: FULL CRATES ==="',
            f"{runner} -p axon-core -p axon-security -p axon-router -p axon-provider -p axon-store -p axon-monty",
            'echo "=== LINUX PHASE 2: LIB UNIT TESTS ==="',
            f"{runner} --lib -p axon-pool -p axon-cli -p axon-context -p axon-bench",
            'echo "=== LINUX PHASE 3: CLIENT FOUNDATION ==="',
            f"CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_CF)} {runner} --manifest-path axon-client-foundation/Cargo.toml --workspace",
        ]

    if mode == "formal":
        formal_kani_sh = r"""(
  set -euo pipefail
  export CARGO_TARGET_DIR=/home/axon/cache/target-kani
  export RUSTC_WRAPPER=""
  export CARGO_BUILD_RUSTC_WRAPPER=""
  export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS=""
  mkdir -p "$CARGO_TARGET_DIR"
  cargo metadata --locked --format-version 1 > /dev/null
  git diff --exit-code HEAD -- Cargo.lock

  help="$(cargo-kani --help)"
  declare -a base_args=("--package" "axon-core")
  if grep -q -- '--locked' <<< "$help"; then
    base_args+=("--locked")
  fi

  declare -a expected_harnesses=(
    kani_proofs::proof_budget_ledger_conservation_across_transitions
    kani_proofs::proof_decide_settlement_conservation_and_bounds
    kani_proofs::proof_delivery_requires_verified_merged_and_zero_unknown
    kani_proofs::proof_replay_idempotency_determinism
    kani_proofs::proof_unknown_hold_cannot_be_spent_by_subsequent_reserve_or_settle
    kani_proofs::proof_validate_relative_path_never_panics_and_rejects_traversal
  )

  python3 - "${expected_harnesses[@]}" <<'PY'
import pathlib
import re
import sys

expected = sys.argv[1:]
found = []
has_proof = False
for raw in pathlib.Path("crates/axon-core/src/kani_proofs.rs").read_text(encoding="utf-8").splitlines():
    s = raw.strip()
    if not s or s.startswith("//"):
        continue
    if s.startswith("#["):
        if "kani::proof" in s:
            has_proof = True
        continue
    m = re.match(r"^(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\b", s)
    if m and has_proof:
        found.append(f"kani_proofs::{m.group(1)}")
    has_proof = False

found.sort()
if found != expected:
    print("Kani harness list mismatch!", file=sys.stderr)
    print(f"Expected ({len(expected)}): {expected}", file=sys.stderr)
    print(f"Found    ({len(found)}): {found}", file=sys.stderr)
    sys.exit(1)
print(f"Kani harness list verified ({len(found)} harnesses).")
PY

  declare -a summary=()
  failed=0
  for h in "${expected_harnesses[@]}"; do
    echo "=== Kani harness: $h ==="
    start_sec=$SECONDS
    set +e
    timeout 180 cargo-kani "${base_args[@]}" --harness "$h" --exact
    rc=$?
    set -e
    elapsed=$((SECONDS - start_sec))
    if [ "$rc" -eq 0 ]; then
      status="PASS"
    elif [ "$rc" -eq 124 ]; then
      status="TIMEOUT(180s)"
      failed=1
    else
      status="FAIL(exit $rc)"
      failed=1
    fi
    echo "[$h] -> $status (${elapsed}s)"
    summary+=("$(printf '%-78s %-15s %4ss' "$h" "$status" "$elapsed")")
  done

  echo ""
  echo "=== Kani Bounded Proof Summary ==="
  printf '%-78s %-15s %5s\n' "Harness" "Status" "Time"
  printf '%-78s %-15s %5s\n' "------------------------------------------------------------------------------" "---------------" "-----"
  for line in "${summary[@]}"; do
    echo "$line"
  done

  git diff --exit-code HEAD -- Cargo.lock
  exit "$failed"
)"""
        return [
            'echo "=== FORMAL PHASE A: LEAN 4 ==="',
            "lean --version",
            "lean -DwarningAsError=true verification/BudgetModel.lean",
            "lean -DwarningAsError=true verification/DeliveryModel.lean",
            'echo "=== FORMAL PHASE B: EXECUTABLE & MODEL CHECKS ==="',
            f"export CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_ROOT)}",
            "cargo test --locked -p axon-core --test spec_conformance",
            "cargo test --locked -p axon-store --test protocol_model_check -- --nocapture",
            "cargo test --locked -p axon-provider --test concurrency_invariants",
            'echo "=== FORMAL PHASE C: KANI BOUNDED PROOFS ==="',
            formal_kani_sh,
        ]

    if mode == "workspace":
        runner = "cargo test --locked --workspace" if args.no_nextest else "cargo nextest run --locked --workspace"
        return [f"export CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_ROOT)}", runner]

    if mode == "cf":
        runner = (
            "cargo test --manifest-path axon-client-foundation/Cargo.toml --locked --workspace"
            if args.no_nextest
            else "cargo nextest run --manifest-path axon-client-foundation/Cargo.toml --locked --workspace"
        )
        return [f"export CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_CF)}", runner]

    if mode == "clippy":
        return [
            f"CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_ROOT)} cargo clippy --workspace --all-targets --locked -- -D warnings",
            f"CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_CF)} cargo clippy --manifest-path axon-client-foundation/Cargo.toml --workspace --all-targets --locked -- -D warnings",
        ]

    if mode == "scripts":
        node_files = " ".join(shlex.quote(f) for f in NODE_TEST_FILES)
        return [
            f"export CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_ROOT)}",
            "python3 -I -B -X utf8 scripts/test_axon_memory.py",
            "python3 -I -B -X utf8 scripts/test_clean_artifacts.py",
            "cargo build --locked -p axon-cli --bin axon",
            f"AXON_TEST_BIN={shlex.quote(REMOTE_TARGET_ROOT + '/debug/axon')} node --test {node_files}",
        ]

    if mode == "all":
        ns = argparse.Namespace(**vars(args))
        lines: list[str] = []
        for sub in ("workspace", "cf", "clippy", "scripts"):
            ns.mode = sub
            lines.append(f'echo "=== PHASE: {sub} ==="')
            lines.extend(build_body_commands(ns))
        return lines

    if mode == "cmd":
        if not args.cmd:
            raise ValueError("--mode cmd requires --cmd '<shell command>'")
        return [f"export CARGO_TARGET_DIR={shlex.quote(REMOTE_TARGET_ROOT)}", args.cmd]

    raise ValueError(f"Unsupported execution mode: {mode}")


def build_remote_script(run_id: str, body_lines: list[str], sync_s: float) -> str:
    exit_file = f"{REMOTE_LOGS_DIR}/{run_id}.exit"
    meta_file = f"{REMOTE_LOGS_DIR}/{run_id}.meta"
    lines = [
        "#!/usr/bin/env bash",
        "set -uo pipefail",
        'export PATH="$HOME/.cargo/bin:$PATH"',
        "export CARGO_TERM_COLOR=never",
        f"export SCCACHE_DIR={shlex.quote(REMOTE_SCCACHE_DIR)}",
        "export SCCACHE_CACHE_SIZE=20G",
        "export SCCACHE_IDLE_TIMEOUT=0",
        DISK_GUARD_SH.strip(),
        "RUN_RC=0",
        "START_EPOCH=$(date +%s)",
        f"finish_run() {{",
        "  local rc=$?",
        "  if [ $RUN_RC -ne 0 ]; then rc=$RUN_RC; fi",
        "  local end_epoch elapsed free_gb scc_hits scc_miss scc_req",
        "  end_epoch=$(date +%s)",
        "  elapsed=$((end_epoch - START_EPOCH))",
        "  free_gb=$(df -BG --output=avail / | tail -n 1 | tr -dc '0-9')",
        '  SCC_STATS=$(sccache --show-stats 2>/dev/null || true)',
        '  scc_req=$(printf "%s\\n" "$SCC_STATS" | awk \'/^Compile requests[[:space:]]/{print $NF; exit}\')',
        '  scc_hits=$(printf "%s\\n" "$SCC_STATS" | awk \'/^Cache hits[[:space:]]/{print $NF; exit}\')',
        '  scc_miss=$(printf "%s\\n" "$SCC_STATS" | awk \'/^Cache misses[[:space:]]/{print $NF; exit}\')',
        '  echo ""',
        '  echo "=== AXON-LAB METRICS ==="',
        f'  echo "run_id={run_id}"',
        f'  echo "sync_s={sync_s:.2f}"',
        '  echo "run_s=${elapsed}"',
        '  echo "exit_code=${rc}"',
        '  echo "disk_free_gb=${free_gb}"',
        '  echo "sccache_requests=${scc_req:-n/a}"',
        '  echo "sccache_hits=${scc_hits:-n/a}"',
        '  echo "sccache_misses=${scc_miss:-n/a}"',
        f'  printf "%s\\n" "$rc" > {shlex.quote(exit_file)}',
        f'  printf \'{{"run_id":"%s","exit_code":%s,"run_s":%s,"disk_free_gb":%s}}\\n\' {shlex.quote(run_id)} "$rc" "$elapsed" "${{free_gb:-0}}" > {shlex.quote(meta_file + ".done")}',
        "  exit $rc",
        "}",
        "trap finish_run EXIT",
        "set -e",
        "check_disk_guard",
        f"cd {shlex.quote(REMOTE_WORK_DIR)}",
        "sccache --start-server >/dev/null 2>&1 || true",
        *body_lines,
    ]
    return "\n".join(lines) + "\n"


def validate_run_id(run_id: str) -> str:
    if not SAFE_RUN_ID_RE.match(run_id):
        raise ValueError(f"Invalid run_id: {run_id!r}")
    return run_id


def make_run_id(mode: str) -> str:
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    short = uuid.uuid4().hex[:6]
    safe_mode = re.sub(r"[^a-zA-Z0-9_-]", "-", mode)[:16]
    return f"{stamp}-{safe_mode}-{short}"


def cmd_status(host: str) -> int:
    sh = "\n".join(
        [
            'export PATH="$HOME/.cargo/bin:$PATH"',
            'echo "=== HOST ==="',
            'echo "ssh_host=' + host + ' hostname=$(hostname) kernel=$(uname -r)"',
            'echo "cpus=$(nproc) mem=$(free -h | awk \'/Mem:/{print $2" total, "$7" avail"}\')"',
            'df -h / | awk \'NR==2{print "disk_root="$2" total, "$3" used, "$4" avail ("$5")"}\'',
            'echo "=== TOOLCHAIN ==="',
            'rustc --version 2>&1 || true',
            'cargo --version 2>&1 || true',
            'cargo nextest --version 2>&1 | head -n 1 || true',
            'sccache --version 2>&1 || true',
            'mold --version 2>&1 || true',
            'node -v 2>&1 || true',
            'python --version 2>&1 || true',
            'lean --version 2>&1 || echo "lean: not installed"',
            'cargo-kani --version 2>&1 || echo "cargo-kani: not installed"',
            'echo "=== CACHES ==="',
            f'du -sh {REMOTE_TARGET_ROOT} {REMOTE_TARGET_CF} {REMOTE_TARGET_KANI} {REMOTE_SCCACHE_DIR} {REMOTE_WORK_DIR} 2>/dev/null || true',
            'echo "=== SCCACHE ==="',
            f'SCCACHE_DIR={REMOTE_SCCACHE_DIR} SCCACHE_CACHE_SIZE=20G sccache --show-stats 2>&1 || true',
            'echo "=== RECENT RUNS ==="',
            f'ls -1t {REMOTE_LOGS_DIR}/*.meta 2>/dev/null | head -n 8 | while read f; do cat "$f"; echo ""; done || true',
        ]
    )
    res = run_ssh(host, "bash -s", input_bytes=sh.encode("utf-8"), capture=False)
    return res.returncode


def cmd_clean(host: str, all_cache: bool) -> int:
    targets = [REMOTE_TARGET_ROOT, REMOTE_TARGET_CF, REMOTE_TARGET_KANI]
    if all_cache:
        targets.append(REMOTE_SCCACHE_DIR)
    quoted = " ".join(shlex.quote(t) for t in targets)
    sh = "\n".join(
        [
            "set -euo pipefail",
            f"rm -rf {quoted}",
            f"mkdir -p {quoted}",
            "df -h /",
        ]
    )
    res = run_ssh(host, "bash -s", input_bytes=sh.encode("utf-8"), capture=False)
    return res.returncode


def cmd_logs(host: str, run_id: str, full: bool) -> int:
    validate_run_id(run_id)
    log_path = f"{REMOTE_LOGS_DIR}/{run_id}.log"
    exit_path = f"{REMOTE_LOGS_DIR}/{run_id}.exit"
    pid_path = f"{REMOTE_LOGS_DIR}/{run_id}.pid"
    tail_cmd = f"cat {shlex.quote(log_path)}" if full else f"tail -n 80 {shlex.quote(log_path)}"
    sh = "\n".join(
        [
            f"if [ -f {shlex.quote(exit_path)} ]; then",
            f'  echo "STATE=DONE exit=$(cat {shlex.quote(exit_path)})"',
            f"elif [ -f {shlex.quote(pid_path)} ] && kill -0 $(cat {shlex.quote(pid_path)}) 2>/dev/null; then",
            f'  echo "STATE=RUNNING pid=$(cat {shlex.quote(pid_path)})"',
            "else",
            '  echo "STATE=UNKNOWN"',
            "fi",
            f"if [ -f {shlex.quote(log_path)} ]; then {tail_cmd}; else echo '(no log file yet)'; fi",
        ]
    )
    res = run_ssh(host, "bash -s", input_bytes=sh.encode("utf-8"), capture=False)
    return res.returncode


def cmd_wait(host: str, run_id: str, full: bool) -> int:
    validate_run_id(run_id)
    exit_path = f"{REMOTE_LOGS_DIR}/{run_id}.exit"
    t0 = time.monotonic()
    while True:
        res = run_ssh(
            host,
            f"if [ -f {shlex.quote(exit_path)} ]; then cat {shlex.quote(exit_path)}; else echo __RUNNING__; fi",
            capture=True,
        )
        if res.returncode != 0:
            time.sleep(2)
            continue
        state = res.stdout.decode("utf-8", errors="replace").strip()
        if state != "__RUNNING__":
            rc = int(state) if state.lstrip("-").isdigit() else 1
            cmd_logs(host, run_id, full=full)
            print(f"[wait] run_id={run_id} finished rc={rc} waited={time.monotonic() - t0:.1f}s")
            return rc
        time.sleep(2)


def upload_text_file(host: str, remote_path: str, content: str, mode: str = "644") -> None:
    cmd = f"cat > {shlex.quote(remote_path)} && chmod {mode} {shlex.quote(remote_path)}"
    res = run_ssh(host, cmd, input_bytes=content.encode("utf-8"))
    if res.returncode != 0:
        err = res.stderr.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"failed to write {remote_path}: {err}")


def run_job(args: argparse.Namespace, repo_root: Path, host: str) -> int:
    t_total = time.monotonic()
    sync_info = sync_to_remote(repo_root, host)
    if args.mode == "sync-only":
        return 0

    body_lines = build_body_commands(args)
    run_id = make_run_id(args.mode)
    script_text = build_remote_script(run_id, body_lines, sync_info["sync_s"])

    script_path = f"{REMOTE_LOGS_DIR}/{run_id}.sh"
    log_path = f"{REMOTE_LOGS_DIR}/{run_id}.log"
    pid_path = f"{REMOTE_LOGS_DIR}/{run_id}.pid"
    meta_path = f"{REMOTE_LOGS_DIR}/{run_id}.meta"

    meta = {
        "run_id": run_id,
        "mode": args.mode,
        "packages": args.package or [],
        "head": sync_info["head"],
        "dirty": sync_info["dirty_count"],
        "host": host,
        "started_at": datetime.now().isoformat(timespec="seconds"),
    }

    upload_text_file(host, script_path, script_text, mode="755")
    upload_text_file(host, meta_path, json.dumps(meta, ensure_ascii=False), mode="644")

    if args.bg:
        launch = (
            f"nohup bash {shlex.quote(script_path)} > {shlex.quote(log_path)} 2>&1 < /dev/null & "
            f"pid=$!; echo $pid > {shlex.quote(pid_path)}; echo $pid"
        )
        res = run_ssh(host, launch, capture=True)
        if res.returncode != 0:
            err = res.stderr.decode("utf-8", errors="replace").strip()
            print(f"[bg] launch failed: {err}", file=sys.stderr)
            return res.returncode or 1
        pid = res.stdout.decode("utf-8", errors="replace").strip()
        print(f"[bg] launched run_id={run_id} pid={pid} host={host}")
        print(f"[bg] logs: python -I -B -X utf8 scripts/remote_test.py --logs {run_id}")
        print(f"[bg] wait: python -I -B -X utf8 scripts/remote_test.py --wait {run_id}")
        return 0

    print(f"[run] run_id={run_id} mode={args.mode} host={host}", flush=True)
    # Stream stdout/stderr live while also saving log on remote.
    run_cmd = f"bash {shlex.quote(script_path)} 2>&1 | tee {shlex.quote(log_path)}; exit ${{PIPESTATUS[0]}}"
    res = run_ssh(host, f"bash -lc {shlex.quote(run_cmd)}", capture=False)
    total_s = time.monotonic() - t_total
    print(f"total_s={total_s:.2f}")
    return res.returncode


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Offload Axon builds/tests to the axon-lab Linux VM.")
    p.add_argument(
        "--mode",
        default="core",
        choices=("sync-only", "crate", "core", "linux", "formal", "workspace", "cf", "clippy", "scripts", "all", "cmd", "status", "clean"),
        help="Execution mode (default: core)",
    )
    p.add_argument("--host", default="auto", help="SSH host alias (default: auto -> axon-lab-lan then axon-lab)")
    p.add_argument("-p", "--package", action="append", help="Crate name for --mode crate (repeatable)")
    p.add_argument("--test", help="Specific integration test target for --mode crate")
    p.add_argument("--lib", action="store_true", help="Run only --lib tests for --mode crate")
    p.add_argument("--no-nextest", action="store_true", help="Use cargo test instead of cargo nextest")
    p.add_argument("--cmd", help="Shell command for --mode cmd")
    p.add_argument("--bg", action="store_true", help="Run detached in background and return run_id")
    p.add_argument("--wait", metavar="RUN_ID", help="Wait for a background run to finish")
    p.add_argument("--logs", metavar="RUN_ID", help="Print status and log tail for a background run")
    p.add_argument("--full", action="store_true", help="Print full log with --logs/--wait")
    p.add_argument("--all-cache", action="store_true", help="Also remove sccache cache with --mode clean")
    return p


def main() -> int:
    configure_stdio()
    parser = build_parser()
    args = parser.parse_args()

    try:
        host = select_host(args.host)
        if args.logs:
            return cmd_logs(host, args.logs, full=args.full)
        if args.wait:
            return cmd_wait(host, args.wait, full=args.full)
        if args.mode == "status":
            return cmd_status(host)
        if args.mode == "clean":
            return cmd_clean(host, all_cache=args.all_cache)
        repo_root = find_repo_root()
        return run_job(args, repo_root, host)
    except KeyboardInterrupt:
        print("\n[aborted] interrupted by user", file=sys.stderr)
        return 130
    except Exception as exc:
        print(f"[error] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
