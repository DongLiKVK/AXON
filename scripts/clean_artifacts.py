#!/usr/bin/env python3
"""Safe Rust build-artifact cleanup and size audit tool for axon-rs.

Uses only the Python 3.10+ standard library. Defaults to read-only dry-run.
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import shutil
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable

GIB = 1024**3
MIB = 1024**2
PROFILE_DIRS = ("debug", "release", "security", "managed", "sandbox")
ALL_TARGET_SUBDIRS = ("debug", "release", "security", "managed", "sandbox", "tmp")
STALE_DEPS_EXTS = frozenset(
    {".exe", ".pdb", ".d", ".rlib", ".rmeta", ".dll", ".lib", ".o", ".a"}
)
LOCAL_BUILD_DIR_NAMES = frozenset({"target", "isotarget", "deps-target"})
ACTIVE_BUILD_PROCS_WIN = frozenset({"cargo.exe", "rustc.exe"})
ACTIVE_BUILD_PROCS_POSIX = ("cargo", "rustc")
FILE_ATTRIBUTE_REPARSE_POINT = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x0400)


def is_link_or_junction(path: Path) -> bool:
    """Return True if path is a symbolic link, Windows junction, or reparse point."""
    try:
        if path.is_symlink():
            return True
    except OSError:
        return True
    is_junction = getattr(path, "is_junction", None)
    if callable(is_junction):
        try:
            if is_junction():
                return True
        except OSError:
            return True
    try:
        st = os.lstat(path)
    except OSError:
        return False
    attrs = getattr(st, "st_file_attributes", 0)
    return bool(attrs & FILE_ATTRIBUTE_REPARSE_POINT)


def is_confined_path(path: Path, repo_root: Path) -> bool:
    """Ensure path and every intermediate ancestor inside repo_root are real entries."""
    try:
        repo_resolved = repo_root.resolve(strict=True)
        path_abs = path if path.is_absolute() else (repo_root / path)
        if not path_abs.exists() and not is_link_or_junction(path_abs):
            return False
        current = path_abs
        seen_repo = False
        while True:
            if current.resolve(strict=False) == repo_resolved:
                seen_repo = True
                break
            if is_link_or_junction(current):
                return False
            parent = current.parent
            if parent == current:
                break
            current = parent
        if not seen_repo:
            return False
        target_resolved = path_abs.resolve(strict=False)
    except OSError:
        return False
    return target_resolved != repo_resolved and target_resolved.is_relative_to(
        repo_resolved
    )


def _clear_readonly_and_retry(func: Callable[[str], Any], path_str: str) -> None:
    try:
        os.chmod(path_str, stat.S_IWRITE | stat.S_IREAD)
    except OSError:
        pass
    func(path_str)


def _onexc_handler(
    func: Callable[[str], Any], path_str: str, _exc: BaseException
) -> None:
    _clear_readonly_and_retry(func, path_str)


def _onerror_handler(
    func: Callable[[str], Any], path_str: str, _exc_info: Any
) -> None:
    _clear_readonly_and_retry(func, path_str)


def safe_remove(path: Path, repo_root: Path) -> bool:
    """Safely delete a real file or directory strictly confined to repo_root."""
    if not is_confined_path(path, repo_root):
        return False
    if path.is_dir():
        if sys.version_info >= (3, 12):
            shutil.rmtree(path, onexc=_onexc_handler)
        else:
            shutil.rmtree(path, onerror=_onerror_handler)
        return not path.exists()
    try:
        path.unlink()
    except PermissionError:
        os.chmod(path, stat.S_IWRITE | stat.S_IREAD)
        path.unlink()
    return not path.exists()


def measure_path_bytes(path: Path) -> int:
    """Compute logical byte size of a file or directory without following links."""
    if is_link_or_junction(path):
        return 0
    try:
        st = os.lstat(path)
    except OSError:
        return 0
    if not stat.S_ISDIR(st.st_mode):
        return st.st_size
    total = 0
    for dirpath, dirnames, filenames in os.walk(path, topdown=True, followlinks=False):
        base = Path(dirpath)
        dirnames[:] = [d for d in dirnames if not is_link_or_junction(base / d)]
        for name in filenames:
            fp = base / name
            if is_link_or_junction(fp):
                continue
            try:
                fst = os.lstat(fp)
            except OSError:
                continue
            if stat.S_ISREG(fst.st_mode):
                total += fst.st_size
    return total


def newest_mtime(path: Path) -> float:
    """Return the newest mtime under path without following links."""
    try:
        latest = os.lstat(path).st_mtime
    except OSError:
        return 0.0
    if is_link_or_junction(path) or not path.is_dir():
        return latest
    for dirpath, dirnames, filenames in os.walk(path, topdown=True, followlinks=False):
        base = Path(dirpath)
        dirnames[:] = [d for d in dirnames if not is_link_or_junction(base / d)]
        for name in filenames:
            fp = base / name
            if is_link_or_junction(fp):
                continue
            try:
                mt = os.lstat(fp).st_mtime
            except OSError:
                continue
            if mt > latest:
                latest = mt
    return latest


def detect_active_build_processes() -> list[str]:
    """Detect active cargo/rustc processes on Windows or POSIX."""
    found: set[str] = set()
    if os.name == "nt":
        try:
            proc = subprocess.run(
                ["tasklist", "/FO", "CSV", "/NH"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=10,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return []
        if proc.returncode != 0:
            return []
        for row in csv.reader(io.StringIO(proc.stdout)):
            if not row:
                continue
            name = row[0].strip().lower()
            if name in ACTIVE_BUILD_PROCS_WIN:
                found.add(name)
        return sorted(found)

    for target_name in ACTIVE_BUILD_PROCS_POSIX:
        try:
            proc = subprocess.run(
                ["pgrep", "-x", target_name],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                found.add(target_name)
        except (OSError, subprocess.SubprocessError):
            break
    return sorted(found)


def default_build_cache_dir() -> Path:
    """Return the default pooled build cache directory (~/.axon-rs/build-cache)."""
    return Path.home() / ".axon-rs" / "build-cache"


def _format_rel(path: Path, repo_root: Path) -> str:
    try:
        return (
            path.resolve(strict=False)
            .relative_to(repo_root.resolve(strict=False))
            .as_posix()
        )
    except (OSError, ValueError):
        return path.as_posix()


def scan_target(
    repo_root: Path,
    *,
    all_target: bool,
    stale_days: float,
    now: float,
) -> list[dict[str, Any]]:
    """Scan <repo>/target for removable build subdirectories or stale files."""
    target_dir = repo_root / "target"
    if not target_dir.is_dir() or is_link_or_junction(target_dir):
        return []
    items: list[dict[str, Any]] = []
    if all_target:
        for name in ALL_TARGET_SUBDIRS:
            sub = target_dir / name
            if not sub.exists() or is_link_or_junction(sub) or not sub.is_dir():
                continue
            if not is_confined_path(sub, repo_root):
                continue
            items.append(
                {
                    "path": _format_rel(sub, repo_root),
                    "_abs": sub,
                    "kind": "target_profile_dir",
                    "bytes": measure_path_bytes(sub),
                    "deleted": False,
                }
            )
        return items

    cutoff = now - max(stale_days, 0.0) * 86400.0
    for profile in PROFILE_DIRS:
        profile_dir = target_dir / profile
        if not profile_dir.is_dir() or is_link_or_junction(profile_dir):
            continue
        deps_dir = profile_dir / "deps"
        if deps_dir.is_dir() and not is_link_or_junction(deps_dir):
            try:
                entries = list(deps_dir.iterdir())
            except OSError:
                entries = []
            for entry in sorted(entries, key=lambda p: p.name):
                if is_link_or_junction(entry):
                    continue
                if entry.suffix.lower() not in STALE_DEPS_EXTS:
                    continue
                try:
                    st = os.lstat(entry)
                except OSError:
                    continue
                if not stat.S_ISREG(st.st_mode) or st.st_mtime >= cutoff:
                    continue
                if not is_confined_path(entry, repo_root):
                    continue
                items.append(
                    {
                        "path": _format_rel(entry, repo_root),
                        "_abs": entry,
                        "kind": "stale_dep_file",
                        "bytes": st.st_size,
                        "deleted": False,
                    }
                )
        inc_dir = profile_dir / "incremental"
        if inc_dir.is_dir() and not is_link_or_junction(inc_dir):
            try:
                entries = list(inc_dir.iterdir())
            except OSError:
                entries = []
            for entry in sorted(entries, key=lambda p: p.name):
                if is_link_or_junction(entry) or not entry.is_dir():
                    continue
                if newest_mtime(entry) >= cutoff:
                    continue
                if not is_confined_path(entry, repo_root):
                    continue
                items.append(
                    {
                        "path": _format_rel(entry, repo_root),
                        "_abs": entry,
                        "kind": "stale_incremental_dir",
                        "bytes": measure_path_bytes(entry),
                        "deleted": False,
                    }
                )
    return items


def scan_local_targets(
    repo_root: Path,
    *,
    min_age_hours: float,
    now: float,
) -> list[dict[str, Any]]:
    """Scan <repo>/.local for nested target/isotarget/deps-target directories."""
    local_dir = repo_root / ".local"
    if not local_dir.is_dir() or is_link_or_junction(local_dir):
        return []
    cutoff = now - max(min_age_hours, 0.0) * 3600.0
    items: list[dict[str, Any]] = []
    for dirpath, dirnames, _filenames in os.walk(
        local_dir, topdown=True, followlinks=False
    ):
        base = Path(dirpath)
        keep: list[str] = []
        for name in sorted(dirnames):
            candidate = base / name
            if is_link_or_junction(candidate):
                continue
            if name in LOCAL_BUILD_DIR_NAMES:
                if not is_confined_path(candidate, repo_root):
                    continue
                if min_age_hours > 0.0 and newest_mtime(candidate) > cutoff:
                    continue
                items.append(
                    {
                        "path": _format_rel(candidate, repo_root),
                        "_abs": candidate,
                        "kind": "local_build_dir",
                        "bytes": measure_path_bytes(candidate),
                        "deleted": False,
                    }
                )
                continue
            keep.append(name)
        dirnames[:] = keep
    return items


def scan_build_cache(
    build_cache_dir: Path,
    *,
    all_target: bool,
    stale_days: float,
    now: float,
) -> list[dict[str, Any]]:
    """Scan pooled build cache (<cache>/<repo-hash>/slot-*) for removable artifacts."""
    if not build_cache_dir.is_dir() or is_link_or_junction(build_cache_dir):
        return []
    items: list[dict[str, Any]] = []
    cutoff = now - max(stale_days, 0.0) * 86400.0
    try:
        repo_hash_entries = list(build_cache_dir.iterdir())
    except OSError:
        return []

    for repo_hash_dir in sorted(repo_hash_entries, key=lambda p: p.name):
        if is_link_or_junction(repo_hash_dir) or not repo_hash_dir.is_dir():
            continue
        if not is_confined_path(repo_hash_dir, build_cache_dir):
            continue
        try:
            slot_entries = list(repo_hash_dir.iterdir())
        except OSError:
            continue
        for slot_dir in sorted(slot_entries, key=lambda p: p.name):
            if not slot_dir.name.startswith("slot-"):
                continue
            if is_link_or_junction(slot_dir) or not slot_dir.is_dir():
                continue
            if not is_confined_path(slot_dir, build_cache_dir):
                continue

            if all_target:
                for name in ALL_TARGET_SUBDIRS:
                    sub = slot_dir / name
                    if not sub.exists() or is_link_or_junction(sub) or not sub.is_dir():
                        continue
                    if not is_confined_path(sub, build_cache_dir):
                        continue
                    rel_posix = _format_rel(sub, build_cache_dir)
                    items.append(
                        {
                            "path": f"build-cache/{rel_posix}",
                            "_abs": sub,
                            "_root": build_cache_dir,
                            "kind": "build_cache_profile_dir",
                            "bytes": measure_path_bytes(sub),
                            "deleted": False,
                        }
                    )
                continue

            for profile in PROFILE_DIRS:
                profile_dir = slot_dir / profile
                if not profile_dir.is_dir() or is_link_or_junction(profile_dir):
                    continue
                if not is_confined_path(profile_dir, build_cache_dir):
                    continue
                deps_dir = profile_dir / "deps"
                if deps_dir.is_dir() and not is_link_or_junction(deps_dir):
                    try:
                        entries = list(deps_dir.iterdir())
                    except OSError:
                        entries = []
                    for entry in sorted(entries, key=lambda p: p.name):
                        if is_link_or_junction(entry):
                            continue
                        if entry.suffix.lower() not in STALE_DEPS_EXTS:
                            continue
                        try:
                            st = os.lstat(entry)
                        except OSError:
                            continue
                        if not stat.S_ISREG(st.st_mode) or st.st_mtime >= cutoff:
                            continue
                        if not is_confined_path(entry, build_cache_dir):
                            continue
                        rel_posix = _format_rel(entry, build_cache_dir)
                        items.append(
                            {
                                "path": f"build-cache/{rel_posix}",
                                "_abs": entry,
                                "_root": build_cache_dir,
                                "kind": "build_cache_stale_dep_file",
                                "bytes": st.st_size,
                                "deleted": False,
                            }
                        )
                inc_dir = profile_dir / "incremental"
                if inc_dir.is_dir() and not is_link_or_junction(inc_dir):
                    try:
                        entries = list(inc_dir.iterdir())
                    except OSError:
                        entries = []
                    for entry in sorted(entries, key=lambda p: p.name):
                        if is_link_or_junction(entry) or not entry.is_dir():
                            continue
                        if newest_mtime(entry) >= cutoff:
                            continue
                        if not is_confined_path(entry, build_cache_dir):
                            continue
                        rel_posix = _format_rel(entry, build_cache_dir)
                        items.append(
                            {
                                "path": f"build-cache/{rel_posix}",
                                "_abs": entry,
                                "_root": build_cache_dir,
                                "kind": "build_cache_stale_incremental_dir",
                                "bytes": measure_path_bytes(entry),
                                "deleted": False,
                            }
                        )
    return items


def _run_git(repo_dir: Path, args: list[str]) -> subprocess.CompletedProcess[str] | None:
    try:
        return subprocess.run(
            ["git", "-C", str(repo_dir), *args],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None


def audit_worktrees(repo_root: Path) -> dict[str, list[dict[str, Any]]]:
    """Read-only audit of Git worktrees under or linked to repo_root."""
    empty: dict[str, list[dict[str, Any]]] = {
        "axon_worktrees": [],
        "clean_zero_ahead": [],
    }
    proc = _run_git(repo_root, ["worktree", "list", "--porcelain"])
    if proc is None or proc.returncode != 0:
        return empty

    entries: list[dict[str, str]] = []
    current: dict[str, str] = {}
    for line in proc.stdout.splitlines():
        if line.startswith("worktree "):
            if current:
                entries.append(current)
            current = {"path": line[len("worktree ") :].strip()}
        elif line.startswith("HEAD "):
            current["head"] = line[len("HEAD ") :].strip()
        elif line.startswith("branch "):
            ref = line[len("branch ") :].strip()
            current["branch"] = ref.removeprefix("refs/heads/")
        elif line == "detached":
            current["branch"] = "(detached)"
    if current:
        entries.append(current)

    repo_resolved = repo_root.resolve(strict=False)
    axon_wt_root = (repo_root / ".axon-worktrees").resolve(strict=False)
    axon_worktrees: list[dict[str, Any]] = []
    clean_zero_ahead: list[dict[str, Any]] = []

    for entry in entries:
        wt_path = Path(entry.get("path", ""))
        wt_resolved = wt_path.resolve(strict=False)
        if wt_resolved == repo_resolved:
            continue
        head = entry.get("head", "")[:12]
        branch = entry.get("branch", "")
        st_proc = _run_git(wt_path, ["status", "--porcelain"])
        dirty = bool(
            st_proc is not None and st_proc.returncode == 0 and st_proc.stdout.strip()
        )
        if wt_resolved.is_relative_to(axon_wt_root):
            axon_worktrees.append(
                {
                    "path": wt_path.as_posix(),
                    "head": head,
                    "dirty": dirty,
                }
            )
            continue
        if dirty:
            continue
        ahead_proc = _run_git(wt_path, ["rev-list", "--count", "main..HEAD"])
        if (
            ahead_proc is not None
            and ahead_proc.returncode == 0
            and ahead_proc.stdout.strip() == "0"
        ):
            clean_zero_ahead.append(
                {
                    "path": wt_path.as_posix(),
                    "branch": branch,
                    "head": head,
                }
            )

    return {
        "axon_worktrees": axon_worktrees,
        "clean_zero_ahead": clean_zero_ahead,
    }


def _dedupe_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[Path] = set()
    result: list[dict[str, Any]] = []
    for item in items:
        abs_path: Path = item["_abs"]
        key = abs_path.resolve(strict=False)
        if key in seen:
            continue
        seen.add(key)
        result.append(item)
    return result


def _fmt_size(num_bytes: int) -> str:
    if num_bytes >= GIB:
        return f"{num_bytes / GIB:.2f} GiB"
    return f"{num_bytes / MIB:.1f} MiB"


def _print_human_report(payload: dict[str, Any]) -> None:
    print(f"Mode: {payload['mode']}")
    print(f"Repo: {payload['repo']}")
    print(
        f"Total size: {_fmt_size(payload['total_bytes_before'])} "
        f"(warn threshold: {payload['warn_gb']:.2f} GiB, "
        f"exceeded: {payload['threshold_exceeded']})"
    )
    if payload.get("build_cache_bytes_before", 0) > 0:
        print(f"Build cache size: {_fmt_size(payload['build_cache_bytes_before'])}")
    print(
        f"Candidates: {len(payload['items'])} item(s), "
        f"reclaimable: {_fmt_size(payload['reclaimable_bytes'])}, "
        f"reclaimed: {_fmt_size(payload['reclaimed_bytes'])}"
    )
    if payload["blocked_by_processes"]:
        procs = ", ".join(payload["blocked_by_processes"])
        print(
            f"Blocked: active build process(es) detected ({procs}); pass --force to override."
        )
    if payload["items"]:
        by_kind: dict[str, tuple[int, int]] = {}
        for item in payload["items"]:
            cnt, sz = by_kind.get(item["kind"], (0, 0))
            by_kind[item["kind"]] = (cnt + 1, sz + int(item["bytes"]))
        for kind, (cnt, sz) in sorted(by_kind.items()):
            print(f"  - {kind}: {cnt} item(s), {_fmt_size(sz)}")
    wt = payload["worktree_audit"]
    if wt["axon_worktrees"] or wt["clean_zero_ahead"]:
        print("Worktree audit (read-only):")
        for entry in wt["axon_worktrees"]:
            state = "dirty" if entry["dirty"] else "clean"
            print(
                f"  - leftover .axon-worktrees: {entry['path']} ({entry['head']}, {state})"
            )
        for entry in wt["clean_zero_ahead"]:
            print(
                f"  - clean ahead=0 worktree: {entry['path']} "
                f"[{entry['branch']}] ({entry['head']})"
            )
    if payload["errors"]:
        print(f"Errors: {len(payload['errors'])}")
        for err in payload["errors"]:
            print(f"  - {err}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Safely inspect and clean stale Rust build artifacts and nested .local target dirs."
    )
    parser.add_argument(
        "--repo",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Repository root path (defaults to parent of scripts/).",
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview removable artifacts without deleting anything (default).",
    )
    mode_group.add_argument(
        "--apply",
        action="store_true",
        help="Actually delete matched artifacts.",
    )
    mode_group.add_argument(
        "--check-only",
        action="store_true",
        help="Audit size threshold only without deleting (exit 2 if exceeded, 0 otherwise).",
    )
    parser.add_argument(
        "--stale-days",
        type=float,
        default=3.0,
        help="Age threshold in days for target/<profile>/deps and incremental entries (default: 3.0).",
    )
    parser.add_argument(
        "--all-target",
        action="store_true",
        help="Target whole target/{debug,release,security,managed,sandbox,tmp} dirs (keeps root target/* files).",
    )
    parser.add_argument(
        "--no-local-targets",
        action="store_true",
        help="Skip scanning .local/ for nested target/isotarget/deps-target directories.",
    )
    parser.add_argument(
        "--local-min-age-hours",
        type=float,
        default=0.0,
        help="Minimum age in hours before nested .local build dirs are selected (default: 0.0).",
    )
    parser.add_argument(
        "--build-cache-dir",
        type=Path,
        default=None,
        help="Pooled build cache root directory (defaults to ~/.axon-rs/build-cache).",
    )
    parser.add_argument(
        "--no-build-cache",
        action="store_true",
        help="Skip scanning the pooled build cache directory.",
    )
    parser.add_argument(
        "--warn-gb",
        type=float,
        default=10.0,
        help="Repository total size warning threshold in GiB (default: 10.0).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Bypass active cargo/rustc process guard during --apply.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit structured JSON output to stdout.",
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    process_checker: Callable[[], list[str]] | None = None,
) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    repo_root = args.repo.resolve(strict=False)
    if args.apply:
        mode = "apply"
    elif args.check_only:
        mode = "check-only"
    else:
        mode = "dry-run"

    now = time.time()
    total_bytes_before = measure_path_bytes(repo_root) if repo_root.exists() else 0
    threshold_exceeded = total_bytes_before > args.warn_gb * GIB

    build_cache_dir = (
        args.build_cache_dir.resolve(strict=False)
        if args.build_cache_dir is not None
        else default_build_cache_dir().resolve(strict=False)
    )
    if (
        not args.no_build_cache
        and build_cache_dir.is_dir()
        and not is_link_or_junction(build_cache_dir)
    ):
        build_cache_bytes_before = measure_path_bytes(build_cache_dir)
    else:
        build_cache_bytes_before = 0

    candidates = scan_target(
        repo_root,
        all_target=args.all_target,
        stale_days=args.stale_days,
        now=now,
    )
    if not args.no_local_targets:
        candidates.extend(
            scan_local_targets(
                repo_root,
                min_age_hours=args.local_min_age_hours,
                now=now,
            )
        )
    if not args.no_build_cache:
        candidates.extend(
            scan_build_cache(
                build_cache_dir,
                all_target=args.all_target,
                stale_days=args.stale_days,
                now=now,
            )
        )
    candidates = _dedupe_items(candidates)
    worktree_audit = audit_worktrees(repo_root)

    reclaimable_bytes = sum(int(item["bytes"]) for item in candidates)
    reclaimed_bytes = 0
    blocked_by_processes: list[str] = []
    errors: list[str] = []
    exit_code = 0

    if mode == "apply":
        checker = process_checker or detect_active_build_processes
        if not args.force:
            blocked_by_processes = list(checker())
        if blocked_by_processes:
            exit_code = 3
        else:
            for item in candidates:
                abs_path: Path = item["_abs"]
                try:
                    deleted = safe_remove(abs_path, item.get("_root", repo_root))
                except OSError as exc:
                    deleted = False
                    errors.append(f"{item['path']}: {exc}")
                item["deleted"] = deleted
                if deleted:
                    reclaimed_bytes += int(item["bytes"])
                elif not any(e.startswith(f"{item['path']}:") for e in errors):
                    errors.append(f"{item['path']}: refused by safety guard")
    elif mode == "check-only":
        exit_code = 2 if threshold_exceeded else 0

    public_items = [
        {
            "path": item["path"],
            "kind": item["kind"],
            "bytes": int(item["bytes"]),
            "deleted": bool(item["deleted"]),
        }
        for item in candidates
    ]

    payload: dict[str, Any] = {
        "mode": mode,
        "repo": repo_root.as_posix(),
        "total_bytes_before": total_bytes_before,
        "build_cache_bytes_before": build_cache_bytes_before,
        "reclaimable_bytes": reclaimable_bytes,
        "reclaimed_bytes": reclaimed_bytes,
        "warn_gb": args.warn_gb,
        "threshold_exceeded": threshold_exceeded,
        "items": public_items,
        "worktree_audit": worktree_audit,
        "blocked_by_processes": blocked_by_processes,
        "errors": errors,
    }

    if args.json:
        import json

        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        _print_human_report(payload)

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
