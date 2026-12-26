#!/usr/bin/env python3
"""Deterministic zero-dependency builder for Axon-Rust.html."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_REPO = SCRIPT_DIR.parents[1]
DATA_FILES = ("health", "abilities", "ideas", "archive", "architecture", "soma_harness", "tracks")
ITERATIONS_TAG = '<script type="application/json" id="axonIterations">'
JSON_SCRIPT_RE = re.compile(
    r'<script\b[^>]*type=["\']application/json["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
PLACEHOLDERS = ("{{STYLES}}", "{{APP_DATA_JSON}}", "{{ITERATIONS_JSON}}", "{{APP_JS}}")
_RUST_TEST_RE = re.compile(r"(?m)^\s*#\[(?:tokio::)?test\b")
_RUST_CFG_TEST_RE = re.compile(r"^\s*#\[cfg\(test\)\]")
_RUST_STRIP_RE = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"')
_RUST_UNSAFE_RE = re.compile(r"\bunsafe\s*(?:\{|fn\b|impl\b|trait\b|extern\b|mod\b)")


def _count_crate_metrics(crate_dir: Path) -> tuple[int, int, int, int]:
    """Return (files, prod_lines, tests, unsafe_count) for a Rust crate directory."""
    files = 0
    prod_lines = 0
    tests = 0
    unsafe_count = 0

    for rs_path in sorted(crate_dir.rglob("*.rs")):
        rel = rs_path.relative_to(crate_dir)
        if "target" in rel.parts:
            continue
        files += 1
        text = rs_path.read_text(encoding="utf-8", errors="replace")
        tests += len(_RUST_TEST_RE.findall(text))

        is_test_file = (
            "tests" in rel.parts
            or rs_path.name == "tests.rs"
            or rs_path.name.endswith("_tests.rs")
        )
        if not is_test_file:
            for line in text.splitlines():
                if _RUST_CFG_TEST_RE.match(line):
                    break
                prod_lines += 1

        stripped = _RUST_STRIP_RE.sub(" ", text)
        unsafe_count += len(_RUST_UNSAFE_RE.findall(stripped))

    return files, prod_lines, tests, unsafe_count


def _read_package_name(cargo_toml: Path, fallback_name: str) -> str:
    try:
        text = cargo_toml.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return fallback_name
    in_pkg = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            in_pkg = stripped == "[package]"
            continue
        if in_pkg:
            m = re.match(r'^name\s*=\s*"([^"]+)"', stripped)
            if m:
                return m.group(1)
    return fallback_name


def scan_client_repo(soma_repo: Path, fallback: dict | None) -> dict | None:
    """Scan sibling axon-soma client repo and merge with curated fallback metadata."""
    fb = fallback if isinstance(fallback, dict) else None
    if not soma_repo.is_dir() or not (soma_repo / "Cargo.toml").is_file():
        return dict(fb) if fb is not None else None

    commit = run_git(soma_repo, "rev-parse", "--short", "HEAD") or (
        str(fb.get("commit")) if fb and fb.get("commit") else "unknown"
    )
    branch = run_git(soma_repo, "rev-parse", "--abbrev-ref", "HEAD") or (
        str(fb.get("branch")) if fb and fb.get("branch") else "main"
    )

    fb_crates_by_name: dict[str, dict] = {}
    fb_order: list[str] = []
    if fb and isinstance(fb.get("crates"), list):
        for item in fb["crates"]:
            if isinstance(item, dict) and item.get("name"):
                cname = str(item["name"])
                fb_crates_by_name[cname] = dict(item)
                fb_order.append(cname)

    discovered: dict[str, dict] = {}
    discovered_order: list[str] = []
    for root_name in ("crates", "apps"):
        parent_dir = soma_repo / root_name
        if not parent_dir.is_dir():
            continue
        for child in sorted(parent_dir.iterdir(), key=lambda p: p.name):
            if not child.is_dir():
                continue
            cargo_toml = child / "Cargo.toml"
            if not cargo_toml.is_file():
                continue
            cname = _read_package_name(cargo_toml, child.name)
            files, prod_lines, tests, unsafe_count = _count_crate_metrics(child)
            curated = fb_crates_by_name.get(cname, {})
            entry = dict(curated)
            entry["name"] = cname
            entry["path"] = f"{root_name}/{child.name}"
            entry["layer"] = str(curated.get("layer", "apps" if root_name == "apps" else "crates"))
            entry["role"] = str(curated.get("role", ""))
            entry["badges"] = list(curated.get("badges", []))
            entry["files"] = files
            entry["prodLines"] = prod_lines
            entry["tests"] = tests
            entry["unsafeCount"] = unsafe_count
            discovered[cname] = entry
            discovered_order.append(cname)

    ordered_names: list[str] = []
    for cname in fb_order:
        if cname in discovered and cname not in ordered_names:
            ordered_names.append(cname)
    for cname in discovered_order:
        if cname not in ordered_names:
            ordered_names.append(cname)

    scanned_crates = [discovered[cname] for cname in ordered_names]
    totals = {
        "crates": len(scanned_crates),
        "files": sum(c["files"] for c in scanned_crates),
        "prodLines": sum(c["prodLines"] for c in scanned_crates),
        "tests": sum(c["tests"] for c in scanned_crates),
        "unsafeCount": sum(c["unsafeCount"] for c in scanned_crates),
    }

    result: dict = {}
    if fb is not None:
        for key in ("name", "edition", "unsafePolicy", "protocolBoundary", "diagramNodes"):
            if key in fb:
                result[key] = fb[key]
    result.setdefault("name", soma_repo.name or "axon-soma")
    result["commit"] = commit
    result["branch"] = branch
    result["crates"] = scanned_crates
    result["totals"] = totals
    return result


@contextmanager
def memory_write_lock(events_path: Path):
    """Acquire exclusive write lock matching scripts/axon_memory.py when events dir exists."""
    if not events_path.parent.is_dir():
        yield
        return
    lock_path = events_path.parent / ".write.lock"
    with lock_path.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            if os.name == "nt":
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(handle, fcntl.LOCK_UN)


def default_output_path() -> Path:
    base = Path(
        os.environ.get("AXON_MEMORY_DIR", str(Path.home() / "Desktop" / "AXON" / "Axon-rs"))
    ).expanduser()
    return base / "Axon-Rust.html"


def canonical_json(obj: object) -> str:
    """Serialize JSON identically to scripts/axon_memory.py (safe inside <script>)."""
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c")


def read_cargo_version(repo: Path) -> str:
    cargo_toml = repo / "Cargo.toml"
    if not cargo_toml.is_file():
        return "0.0.0"
    text = cargo_toml.read_text(encoding="utf-8")
    in_ws_pkg = False
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            in_ws_pkg = stripped == "[workspace.package]"
            continue
        if in_ws_pkg:
            m = re.match(r'^version\s*=\s*"([^"]+)"', stripped)
            if m:
                return m.group(1)
    m = re.search(r'(?m)^version\s*=\s*"([^"]+)"', text)
    return m.group(1) if m else "0.0.0"


def run_git(repo: Path, *args: str) -> str | None:
    try:
        proc = subprocess.run(
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", str(repo), *args],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    return proc.stdout.decode("utf-8", errors="replace").strip()


def read_git_info(repo: Path, health: dict) -> dict:
    fallback_commit = str(health.get("commit") or health.get("shortCommit") or "unknown")
    fallback_full = str(health.get("fullCommit") or fallback_commit)
    fallback_describe = str(health.get("describe") or health.get("version") or fallback_commit)

    short_sha = run_git(repo, "rev-parse", "--short", "HEAD") or fallback_commit
    full_sha = run_git(repo, "rev-parse", "HEAD") or fallback_full
    describe = run_git(repo, "describe", "--tags", "--always") or fallback_describe

    recent_commits: list[dict] = []
    log_out = run_git(repo, "log", "-10", "--format=%h%x09%ct%x09%s")
    if log_out:
        for line in log_out.splitlines():
            parts = line.split("\t", 2)
            if len(parts) == 3:
                sha, ts_raw, subject = parts
                try:
                    ts = int(ts_raw)
                except ValueError:
                    ts = 0
                recent_commits.append({"hash": sha, "timestamp": ts, "subject": subject})

    return {
        "commit": short_sha,
        "fullCommit": full_sha,
        "describe": describe,
        "recentCommits": recent_commits,
    }


def read_events_readonly(events_path: Path) -> list:
    """Strictly read-only loader for Axon-Iterations/events.jsonl."""
    if not events_path.is_file():
        return []
    events: list = []
    raw = events_path.read_bytes()
    for idx, line in enumerate(raw.splitlines(), 1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            events.append(json.loads(stripped.decode("utf-8")))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Failed to parse {events_path} line {idx}: {exc}") from exc
    return events


def read_built_at() -> str:
    epoch = os.environ.get("SOURCE_DATE_EPOCH")
    if epoch is not None:
        try:
            return datetime.fromtimestamp(int(epoch), tz=timezone.utc).isoformat(timespec="seconds")
        except ValueError:
            pass
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def merge_architecture(
    architecture: dict,
    manifest: dict,
    file_budget: dict,
    health: dict,
    git_info: dict,
) -> dict:
    arch = dict(architecture)
    manifest_crates = manifest.get("crates", [])
    manifest_modules = manifest.get("modules", [])

    # Build reverse dependency map (dependents)
    dependents_map: dict[str, list[str]] = {c["crate"]: [] for c in manifest_crates}
    for c in manifest_crates:
        cname = c["crate"]
        for dep in c.get("deps", []):
            if dep in dependents_map:
                dependents_map[dep].append(cname)
    for dep_list in dependents_map.values():
        dep_list.sort()

    # Group modules and invariants by crate
    modules_by_crate: dict[str, list[dict]] = {}
    invariants_by_crate: dict[str, set[str]] = {}
    for mod in manifest_modules:
        cname = mod.get("crate", "")
        if not cname:
            continue
        invs = list(mod.get("invariants", []))
        invariants_by_crate.setdefault(cname, set()).update(invs)
        modules_by_crate.setdefault(cname, []).append(
            {
                "path": mod.get("path", ""),
                "prodLines": int(mod.get("prod_lines", 0)),
                "role": mod.get("role", ""),
                "invariants": invs,
                "verifyCmd": mod.get("fast_verify_cmd", ""),
            }
        )

    # Index existing curated crate metadata from architecture.json
    health_by_crate: dict[str, dict] = {}
    for hc in health.get("crates", []):
        if isinstance(hc, dict) and hc.get("name"):
            health_by_crate[str(hc["name"]).removeprefix("cf/")] = hc

    crate_meta = arch.get("crateMeta", {}) if isinstance(arch.get("crateMeta"), dict) else {}

    existing_crates = arch.get("crates", [])
    existing_by_name: dict[str, dict] = {}
    existing_order: list[str] = []
    if isinstance(existing_crates, list):
        for item in existing_crates:
            if isinstance(item, dict):
                key = item.get("name") or item.get("crate") or item.get("id")
                if key:
                    existing_by_name[str(key)] = dict(item)
                    existing_order.append(str(key))
    elif isinstance(existing_crates, dict):
        for key, item in existing_crates.items():
            if isinstance(item, dict):
                existing_by_name[str(key)] = dict(item)
                existing_order.append(str(key))

    manifest_by_name = {c["crate"]: c for c in manifest_crates}
    ordered_names: list[str] = []
    for name in existing_order:
        if name in manifest_by_name and name not in ordered_names:
            ordered_names.append(name)
    for c in manifest_crates:
        name = c["crate"]
        if name not in ordered_names:
            ordered_names.append(name)

    merged_crates: list[dict] = []
    total_files = 0
    total_prod_lines = 0
    total_protected_tests = 0

    for name in ordered_names:
        live = manifest_by_name[name]
        entry = dict(existing_by_name.get(name, {}))
        deps = sorted(live.get("deps", []))
        dependents = dependents_map.get(name, [])
        file_count = int(live.get("file_count", 0))
        prod_lines = int(live.get("prod_lines", 0))
        protected_tests = list(live.get("protected_tests", []))
        invariants = sorted(invariants_by_crate.get(name, set()))
        crate_modules = sorted(
            modules_by_crate.get(name, []),
            key=lambda m: (-m["prodLines"], m["path"]),
        )

        cm = crate_meta.get(name, {}) if isinstance(crate_meta.get(name), dict) else {}
        hc = health_by_crate.get(name, {})
        scan_root = live.get("scan_root", entry.get("scanRoot", "crates"))
        is_acf = scan_root == "axon-client-foundation"
        top_mods = cm.get("topModules") or [
            {"name": m["path"].split("/src/")[-1], "lines": m["prodLines"], "role": m["role"]}
            for m in crate_modules[:10]
        ]

        entry["name"] = name
        entry.setdefault("crate", name)
        entry["workspace"] = "acf" if is_acf else "main"
        entry["scanRoot"] = scan_root
        entry["layer"] = cm.get("layer", hc.get("layer", entry.get("layer", "")))
        entry["role"] = cm.get("role", entry.get("role", ""))
        entry["badges"] = list(cm.get("badges", entry.get("badges", [])))
        entry["tier"] = cm.get("tier", entry.get("tier", 0))
        entry["topModules"] = top_mods
        entry["srcFiles"] = file_count
        entry["fileCount"] = file_count
        entry["totalFiles"] = int(hc.get("files", file_count))
        entry["prodLines"] = prod_lines
        entry["totalLines"] = int(hc.get("loc", prod_lines))
        entry["tests"] = int(hc.get("tests", 0))
        entry["unsafeCount"] = int(hc.get("unsafe", 0))
        entry["unwrapCount"] = int(hc.get("unwraps", 0))
        entry["hotspot"] = str(hc.get("hotspot", ""))
        entry["health"] = str(hc.get("health", "健康稳固"))
        entry["tone"] = str(hc.get("tone", "done"))
        entry["deps"] = deps
        entry["dependents"] = dependents
        entry["verifyCmd"] = live.get("fast_verify_cmd", entry.get("verifyCmd", ""))
        entry["protectedTestCount"] = len(protected_tests)
        entry["invariants"] = invariants
        merged_crates.append(entry)

        total_files += file_count
        total_prod_lines += prod_lines
        total_protected_tests += len(protected_tests)

    prod_ceilings = file_budget.get("prod_line_ceilings", {})
    long_fn_budgets = file_budget.get("long_fn_budgets", {})
    totals = dict(arch.get("totals", {})) if isinstance(arch.get("totals"), dict) else {}
    totals.update(
        {
            "crates": len(merged_crates),
            "files": total_files,
            "prodLines": total_prod_lines,
            "modules": len(manifest_modules),
            "protectedTests": total_protected_tests,
            "prodLineCeilings": len(prod_ceilings) if isinstance(prod_ceilings, dict) else 0,
            "longFnBudgets": len(long_fn_budgets) if isinstance(long_fn_budgets, dict) else 0,
        }
    )

    ifaces = arch.get("interfaces", {}) if isinstance(arch.get("interfaces"), dict) else {}
    merged_crates.sort(key=lambda c: (0 if c["workspace"] == "main" else 1, -c["totalLines"]))
    totals.update(
        {
            "mainCrates": sum(1 for c in merged_crates if c["workspace"] == "main"),
            "acfCrates": sum(1 for c in merged_crates if c["workspace"] == "acf"),
            "srcFiles": total_files,
            "totalFiles": sum(c["totalFiles"] for c in merged_crates),
            "totalLines": sum(c["totalLines"] for c in merged_crates),
            "mainProdLines": sum(c["prodLines"] for c in merged_crates if c["workspace"] == "main"),
            "mainTotalLines": sum(c["totalLines"] for c in merged_crates if c["workspace"] == "main"),
            "acfProdLines": sum(c["prodLines"] for c in merged_crates if c["workspace"] == "acf"),
            "acfTotalLines": sum(c["totalLines"] for c in merged_crates if c["workspace"] == "acf"),
            "rustTests": sum(c["tests"] for c in merged_crates),
            "nodeTests": int(arch.get("nodeTests", 111)),
            "unsafeCount": sum(c["unsafeCount"] for c in merged_crates),
            "unwrapCount": sum(c["unwrapCount"] for c in merged_crates),
            "cliCount": len(ifaces.get("cli", [])),
            "mcpCount": len(ifaces.get("mcp", [])),
            "httpCount": len(ifaces.get("http", [])),
            "ratchetCeilings": len(prod_ceilings) if isinstance(prod_ceilings, dict) else 0,
        }
    )
    arch["commit"] = git_info["commit"]
    arch["fullCommit"] = git_info["fullCommit"]
    arch["describe"] = git_info["describe"]
    arch["crates"] = merged_crates
    arch["totals"] = totals
    arch.pop("crateMeta", None)
    return arch


def _compact_css(css: str) -> str:
    s = re.sub(r"/\*[\s\S]*?\*/", "", css)
    s = re.sub(r"\s+", " ", s).strip()
    s = re.sub(r"\s*([{};,])\s*", r"\1", s)
    s = re.sub(r":\s+", ":", s)
    return s.replace(";}", "}")


def _compact_js_unit(js_text: str) -> str:
    out: list[str] = []
    in_block_comment = False
    for raw in js_text.splitlines():
        ln = raw.lstrip(" \t")
        if in_block_comment:
            if "*/" in ln:
                in_block_comment = False
                ln = ln.split("*/", 1)[1].lstrip(" \t")
            else:
                continue
        if ln.startswith("/*"):
            if "*/" in ln:
                ln = ln.split("*/", 1)[1].lstrip(" \t")
            else:
                in_block_comment = True
                continue
        if not ln or ln.startswith("//"):
            continue
        out.append(ln.rstrip())
    return "\n".join(out)


def check_js_syntax(js_code: str) -> None:
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", suffix=".js", prefix="axon-dash-check-", delete=False
        ) as handle:
            handle.write(js_code)
            tmp_path = Path(handle.name)
        proc = subprocess.run(
            ["node", "--check", str(tmp_path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
            check=False,
        )
        if proc.returncode != 0:
            err = proc.stderr.decode("utf-8", errors="replace").strip()
            out = proc.stdout.decode("utf-8", errors="replace").strip()
            raise RuntimeError(f"node --check failed:\n{err or out}")
    finally:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)


def validate_html(html: str, app_data_json: str, iterations_json: str) -> None:
    for token in PLACEHOLDERS:
        if token in html:
            raise ValueError(f"Unreplaced template placeholder remaining: {token}")

    if html.count(ITERATIONS_TAG) != 1 or html.count('id="axonIterations"') != 1:
        raise ValueError("Generated HTML must contain exactly one id=\"axonIterations\" script tag")

    if "</script" in app_data_json.lower():
        raise ValueError("Unescaped </script found in axonAppData JSON payload")
    if "</script" in iterations_json.lower():
        raise ValueError("Unescaped </script found in axonIterations JSON payload")

    for match in JSON_SCRIPT_RE.finditer(html):
        body = match.group(1)
        if "</script" in body.lower():
            raise ValueError("Unescaped </script found inside a JSON script tag")
        try:
            json.loads(body)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON inside application/json script tag: {exc}") from exc


def write_atomic(output_path: Path, content: bytes) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=output_path.parent,
            prefix=".axon-dashboard-",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, output_path)
        tmp_path = None
    finally:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)


def run_git_raw(repo: Path, *args: str) -> str | None:
    """Run git and preserve leading whitespace (important for porcelain status)."""
    try:
        proc = subprocess.run(
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-c", "core.quotepath=false", "-C", str(repo), *args],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    return proc.stdout.decode("utf-8", errors="replace").rstrip("\r\n")


def _scan_recent_files(repo_path: Path, roots: tuple[str, ...], exts: tuple[str, ...], limit: int = 8) -> list[list]:
    found: list[list] = []
    skip_dirs = {".git", "target", "node_modules", "__pycache__", "vendor"}
    for root_name in roots:
        target = repo_path / root_name
        if not target.is_dir():
            continue
        for folder, dirs, files in os.walk(target, followlinks=False):
            dirs[:] = [d for d in dirs if d not in skip_dirs]
            base = Path(folder)
            for fname in files:
                if not fname.lower().endswith(exts):
                    continue
                fp = base / fname
                try:
                    found.append([fp.relative_to(repo_path).as_posix(), int(fp.stat().st_mtime * 1000)])
                except OSError:
                    continue
    found.sort(key=lambda item: -item[1])
    return found[:limit]


def _scan_git_track(repo_path: Path, file_roots: tuple[str, ...], exts: tuple[str, ...]) -> dict:
    """Read-only git & recent file snapshot for a parallel development track."""
    if not repo_path.is_dir():
        return {
            "online": False,
            "path": str(repo_path),
            "branch": "",
            "head": "",
            "fullHead": "",
            "ahead": 0,
            "behind": 0,
            "hasUpstream": False,
            "dirty": None,
            "dirtyFiles": [],
            "git": [],
            "files": [],
            "latestCommitTime": 0,
        }

    branch = run_git(repo_path, "branch", "--show-current") or run_git(repo_path, "rev-parse", "--abbrev-ref", "HEAD") or ""
    head = run_git(repo_path, "rev-parse", "--short", "HEAD") or ""
    full_head = run_git(repo_path, "rev-parse", "HEAD") or ""

    ahead, behind, has_upstream = 0, 0, False
    ab_out = run_git(repo_path, "rev-list", "--left-right", "--count", "@{u}...HEAD")
    if ab_out:
        parts = ab_out.split()
        if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            behind, ahead, has_upstream = int(parts[0]), int(parts[1]), True

    porcelain = run_git_raw(repo_path, "status", "--porcelain=v1", "--untracked-files=all")
    dirty_files: list[list[str]] = []
    dirty_count: int | None = None
    if porcelain is not None:
        raw_lines = [ln for ln in porcelain.splitlines() if ln.strip()]
        dirty_count = len(raw_lines)
        for ln in raw_lines[:12]:
            code = ln[:2].strip() or "?"
            fpath = ln[3:] if len(ln) > 3 else ln
            dirty_files.append([code, fpath[:140]])

    git_hist: list[list] = []
    log_out = run_git(repo_path, "log", "-10", "--format=%h%x09%ct%x09%s")
    if log_out:
        for ln in log_out.splitlines():
            cols = ln.split("\t", 2)
            if len(cols) == 3 and cols[1].isdigit():
                git_hist.append([cols[0], int(cols[1]) * 1000, cols[2][:160]])

    recent_files = _scan_recent_files(repo_path, file_roots, exts, limit=8)
    return {
        "online": True,
        "path": repo_path.name,
        "branch": branch or "HEAD",
        "head": head,
        "fullHead": full_head,
        "ahead": ahead,
        "behind": behind,
        "hasUpstream": has_upstream,
        "dirty": dirty_count,
        "dirtyFiles": dirty_files,
        "git": git_hist,
        "files": recent_files,
        "latestCommitTime": git_hist[0][1] if git_hist else 0,
    }


def _read_json_safe(path: Path) -> dict | None:
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def _scan_site_metrics(site_repo: Path) -> dict:
    """Compact read-only summary for axon-soma-site static portal."""
    if not site_repo.is_dir():
        return {}
    cfg = _read_json_safe(site_repo / "public" / "data" / "site_config.json") or {}
    lb = _read_json_safe(site_repo / "public" / "data" / "leaderboard.v1.json") or {}
    rel = _read_json_safe(site_repo / "public" / "data" / "releases.json") or {}

    public_files = 0
    pub_dir = site_repo / "public"
    if pub_dir.is_dir():
        for _, dirs, files in os.walk(pub_dir, followlinks=False):
            dirs[:] = [d for d in dirs if d not in {".git", "node_modules", "__pycache__"}]
            public_files += len(files)

    py_tests = 0
    tests_dir = site_repo / "tests"
    if tests_dir.is_dir():
        for tp in tests_dir.glob("test_*.py"):
            try:
                py_tests += len(re.findall(r"(?m)^\s*def test_", tp.read_text(encoding="utf-8", errors="replace")))
            except OSError:
                continue

    cr = lb.get("commit_reveal") if isinstance(lb.get("commit_reveal"), dict) else {}
    entries_out: list[dict] = []
    for ent in (lb.get("entries") or [])[:6]:
        if not isinstance(ent, dict):
            continue
        sm = ent.get("summary") if isinstance(ent.get("summary"), dict) else {}
        entries_out.append(
            {
                "name": str(ent.get("display_name") or ent.get("runner") or ""),
                "runner": str(ent.get("runner") or ""),
                "model": str(ent.get("model_id") or ""),
                "passed": int(sm.get("passed_tasks", 0) or 0),
                "total": int(sm.get("total_tasks", 0) or 0),
                "passAt1": sm.get("pass_at_1"),
                "cacheHitPct": sm.get("cache_hit_rate_pct"),
                "p50Ms": sm.get("p50_ms"),
            }
        )

    platforms_out: list[list] = []
    for pl in (rel.get("platforms") or [])[:8]:
        if not isinstance(pl, dict):
            continue
        platforms_out.append(
            [
                str(pl.get("id") or ""),
                str(pl.get("label") or pl.get("id") or ""),
                bool(pl.get("available")),
                str(pl.get("artifact_name") or ""),
            ]
        )

    return {
        "version": str(cfg.get("version") or ""),
        "siteUrl": str(cfg.get("site_url") or ""),
        "license": str(cfg.get("license_spdx") or rel.get("license") or ""),
        "publicFiles": public_files,
        "pyTests": py_tests,
        "leaderboard": {
            "tier": str(lb.get("execution_tier") or "UNKNOWN"),
            "isRealVerified": bool(lb.get("is_real_verified")),
            "somaSha": str(lb.get("soma_git_sha") or "")[:10],
            "generatedAt": str(lb.get("generated_at_utc") or ""),
            "totalTasks": int(cr.get("total_tasks", 0) or 0),
            "splits": cr.get("splits") if isinstance(cr.get("splits"), dict) else {},
            "suiteSha": str(cr.get("suite_sha256") or "")[:12],
            "overfitAlert": bool(cr.get("overfitting_alert")),
            "trajectories": len(lb.get("trajectory_index") or []),
            "historyCount": len(lb.get("history") or []),
            "entries": entries_out,
        },
        "releases": {
            "status": str(rel.get("status") or "source_only"),
            "latestTag": rel.get("latest_tag"),
            "somaSha": str(rel.get("soma_git_sha") or "")[:10],
            "mirror": str(rel.get("mirror_name") or cfg.get("mirror_region") or ""),
            "platforms": platforms_out,
        },
    }


def build_tracks_data(
    repo: Path,
    soma_repo: Path,
    site_repo: Path,
    curated_tracks: dict,
    health: dict,
    soma_harness: dict,
    architecture: dict,
    client_repo: dict | None,
    file_budget: dict,
    version: str,
) -> dict:
    raw_items = curated_tracks.get("tracks") if isinstance(curated_tracks.get("tracks"), dict) else {}
    engine_scan = _scan_git_track(repo, ("crates", "scripts", "docs"), (".rs", ".py", ".mjs", ".md", ".toml"))
    client_scan = _scan_git_track(soma_repo, ("crates", "apps", "benchmarks", "docs"), (".rs", ".js", ".css", ".html", ".py", ".md", ".toml"))
    site_scan = _scan_git_track(site_repo, ("public", "scripts", "tests", "deploy", "docs"), (".html", ".css", ".js", ".py", ".json", ".ps1", ".conf", ".md"))

    arch_totals = architecture.get("totals", {}) if isinstance(architecture.get("totals"), dict) else {}
    cr_totals = (client_repo or {}).get("totals", {}) if isinstance(client_repo, dict) else {}
    soma_version = read_cargo_version(soma_repo) if soma_repo.is_dir() else "0.1.0"
    soma_ui_files = 0
    ui_dir = soma_repo / "apps" / "soma-desktop" / "ui"
    if ui_dir.is_dir():
        soma_ui_files = sum(1 for p in ui_dir.rglob("*") if p.is_file())

    engine_item = dict(raw_items.get("engine") or {})
    engine_item.update(engine_scan)
    engine_item["metrics"] = {
        "version": version,
        "score": health.get("overallScore"),
        "grade": health.get("grade"),
        "crates": int(arch_totals.get("crates", 12)),
        "prodLines": int(arch_totals.get("prodLines", 0)),
        "rsFiles": int(arch_totals.get("totalFiles", 0)),
        "rustTests": int(arch_totals.get("rustTests", 0)),
        "prodLineCeilings": len(file_budget.get("prod_line_ceilings", {})),
        "longFnBudgets": len(file_budget.get("long_fn_budgets", {})),
    }

    soma_meta = soma_harness.get("meta") if isinstance(soma_harness.get("meta"), dict) else {}
    client_item = dict(raw_items.get("client") or {})
    client_item.update(client_scan)
    client_item["metrics"] = {
        "version": soma_version,
        "score": soma_meta.get("overallScore"),
        "grade": soma_meta.get("grade"),
        "dimTotal": soma_meta.get("dimTotal"),
        "dimMax": soma_meta.get("dimMax"),
        "crates": int(cr_totals.get("crates", 13)),
        "prodLines": int(cr_totals.get("prodLines", 0)),
        "rsFiles": int(cr_totals.get("files", 0)),
        "tests": int(cr_totals.get("tests", 0)),
        "unsafeCount": int(cr_totals.get("unsafeCount", 0)),
        "uiFiles": soma_ui_files,
    }

    site_item = dict(raw_items.get("site") or {})
    site_item.update(site_scan)
    site_item["metrics"] = _scan_site_metrics(site_repo)

    return {
        "updatedAt": read_built_at(),
        "order": ["engine", "client", "site"],
        "crossLinks": list(curated_tracks.get("crossLinks") or []),
        "items": {
            "engine": engine_item,
            "client": client_item,
            "site": site_item,
        },
    }


def build_dashboard(
    repo: Path,
    output: Path,
    events_path: Path,
    check_js: bool = False,
    soma_repo: Path | None = None,
    site_repo: Path | None = None,
) -> dict:
    dashboard_dir = repo / "scripts" / "dashboard"
    data_dir = dashboard_dir / "data"
    src_dir = dashboard_dir / "src"
    js_dir = src_dir / "js"

    # Load static curated JSON data files
    loaded_data: dict[str, dict] = {}
    for name in DATA_FILES:
        path = data_dir / f"{name}.json"
        if not path.is_file():
            raise FileNotFoundError(f"Missing dashboard data file: {path}")
        loaded_data[name] = json.loads(path.read_text(encoding="utf-8"))

    # Load live repo truth
    version = read_cargo_version(repo)
    manifest = json.loads((repo / "scripts" / "module_manifest.json").read_text(encoding="utf-8"))
    file_budget = json.loads((repo / "scripts" / "file_budget.json").read_text(encoding="utf-8"))
    git_info = read_git_info(repo, loaded_data["health"])

    architecture = merge_architecture(loaded_data["architecture"], manifest, file_budget, loaded_data["health"], git_info)
    soma_dir = soma_repo if soma_repo is not None else (repo.parent / "axon-soma")
    site_dir = site_repo if site_repo is not None else (repo.parent / "axon-soma-site")
    client_repo = scan_client_repo(soma_dir, architecture.get("clientRepo"))
    if client_repo:
        architecture["clientRepo"] = client_repo
        cr_totals = client_repo.get("totals", {}) if isinstance(client_repo.get("totals"), dict) else {}
        cr_crates = client_repo.get("crates", []) if isinstance(client_repo.get("crates"), list) else []
        arch_totals = architecture.setdefault("totals", {})
        arch_totals["somaCrates"] = int(cr_totals.get("crates", len(cr_crates)))
        arch_totals["somaProdLines"] = int(
            cr_totals.get(
                "prodLines",
                sum(int(c.get("prodLines", 0)) for c in cr_crates if isinstance(c, dict)),
            )
        )
        arch_totals["somaTests"] = int(
            cr_totals.get(
                "tests",
                sum(int(c.get("tests", 0)) for c in cr_crates if isinstance(c, dict)),
            )
        )
    evaluated_at = (
        loaded_data["health"].get("evaluatedAt")
        or loaded_data["health"].get("evaluated_at")
        or read_built_at()
    )
    meta = {
        "commit": git_info["commit"],
        "fullCommit": git_info["fullCommit"],
        "describe": git_info["describe"],
        "version": version,
        "evaluatedAt": evaluated_at,
        "builtAt": read_built_at(),
        "recentCommits": git_info["recentCommits"],
        "git": [[c["hash"], c["timestamp"] * 1000, c["subject"]] for c in git_info["recentCommits"]],
        "rustFiles": architecture.get("totals", {}).get("totalFiles", 0),
        "fileBudget": {
            "prodLineCeilings": len(file_budget.get("prod_line_ceilings", {})),
            "longFnBudgets": len(file_budget.get("long_fn_budgets", {})),
        },
    }

    tracks_data = build_tracks_data(
        repo=repo,
        soma_repo=soma_dir,
        site_repo=site_dir,
        curated_tracks=loaded_data["tracks"],
        health=loaded_data["health"],
        soma_harness=loaded_data["soma_harness"],
        architecture=architecture,
        client_repo=client_repo,
        file_budget=file_budget,
        version=version,
    )

    app_data = {
        "meta": meta,
        "health": loaded_data["health"],
        "abilities": loaded_data["abilities"],
        "ideas": loaded_data["ideas"],
        "archive": loaded_data["archive"],
        "architecture": architecture,
        "somaHarness": loaded_data["soma_harness"],
        "tracks": tracks_data,
    }

    app_data_json = canonical_json(app_data)

    styles_css = _compact_css((src_dir / "styles.css").read_text(encoding="utf-8"))
    template_html = (src_dir / "template.html").read_text(encoding="utf-8")
    js_files = sorted(js_dir.glob("*.js"), key=lambda p: p.name)
    if not js_files:
        raise FileNotFoundError(f"No JS source files found in {js_dir}")
    app_js = "\n".join(_compact_js_unit(p.read_text(encoding="utf-8")) for p in js_files) + "\n"

    if check_js:
        check_js_syntax(app_js)

    with memory_write_lock(events_path):
        events = read_events_readonly(events_path)
        iterations_json = canonical_json(events)
        html = (
            template_html.replace("{{STYLES}}", styles_css)
            .replace("{{APP_DATA_JSON}}", app_data_json)
            .replace("{{ITERATIONS_JSON}}", iterations_json)
            .replace("{{APP_JS}}", app_js)
        )
        validate_html(html, app_data_json, iterations_json)
        html_bytes = html.encode("utf-8")
        write_atomic(output, html_bytes)

    stats = {
        "output": str(output),
        "template_bytes": len(template_html.encode("utf-8")),
        "css_bytes": len(styles_css.encode("utf-8")),
        "js_bytes": len(app_js.encode("utf-8")),
        "app_data_bytes": len(app_data_json.encode("utf-8")),
        "iterations_bytes": len(iterations_json.encode("utf-8")),
        "total_bytes": len(html_bytes),
        "html_without_iterations_bytes": len(html_bytes) - len(iterations_json.encode("utf-8")),
        "events_count": len(events),
        "js_files": [p.name for p in js_files],
    }
    return stats


def format_size(n: int) -> str:
    return f"{n:,} B ({n / 1024:.1f} KiB)"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build Axon-Rust.html dashboard deterministically.")
    parser.add_argument(
        "--repo",
        type=Path,
        default=DEFAULT_REPO,
        help="Path to the Axon repository root (default: 2 levels up from build.py).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output HTML path (default: <AXON_MEMORY_DIR or ~/Desktop/AXON/Axon-rs>/Axon-Rust.html).",
    )
    parser.add_argument(
        "--events",
        type=Path,
        default=None,
        help="Read-only events.jsonl path (default: <output_dir>/Axon-Iterations/events.jsonl).",
    )
    parser.add_argument(
        "--check-js",
        action="store_true",
        help="Run `node --check` on the assembled inline JS before writing output.",
    )
    parser.add_argument(
        "--soma-repo",
        type=Path,
        default=None,
        help="Optional path to sibling axon-soma client repo; defaults to <repo>/../axon-soma.",
    )
    parser.add_argument(
        "--site-repo",
        type=Path,
        default=None,
        help="Optional path to sibling axon-soma-site portal repo; defaults to <repo>/../axon-soma-site.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    repo = args.repo.resolve()
    output = (args.output if args.output is not None else default_output_path()).expanduser().resolve()
    events_path = (
        args.events.expanduser().resolve()
        if args.events is not None
        else (output.parent / "Axon-Iterations" / "events.jsonl")
    )
    soma_repo = args.soma_repo.expanduser().resolve() if args.soma_repo else None
    site_repo = args.site_repo.expanduser().resolve() if args.site_repo else None

    stats = build_dashboard(
        repo=repo,
        output=output,
        events_path=events_path,
        check_js=args.check_js,
        soma_repo=soma_repo,
        site_repo=site_repo,
    )
    print(f"Built {stats['output']}")
    print(f"  HTML template : {format_size(stats['template_bytes'])}")
    print(f"  CSS           : {format_size(stats['css_bytes'])}")
    print(f"  JS ({len(stats['js_files'])} files) : {format_size(stats['js_bytes'])}")
    print(f"  axonAppData   : {format_size(stats['app_data_bytes'])}")
    print(f"  axonIterations: {format_size(stats['iterations_bytes'])} ({stats['events_count']} events)")
    print(f"  Total (no ev) : {format_size(stats['html_without_iterations_bytes'])}")
    print(f"  Total         : {format_size(stats['total_bytes'])}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
