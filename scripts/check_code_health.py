#!/usr/bin/env python3
"""Axon anti-monolith maintainability gate and budget ratchet tool.

Stdlib-only (Python 3.10+). Enforces:
  1. Production line ceilings (hard limit 1200, soft warn 800, ratcheted legacy).
  2. Inline #[cfg(test)] mod ... { ... } line ceilings (hard limit 300, ratcheted).
  3. Production function length budgets (hard limit 120 lines, ratcheted).
  4. Forbidden catch-all filenames (utils.rs, helpers.rs, part1.rs, etc.).
  5. Crate dependency DAG (allowlist, no cross-workspace deps, zero cycles).
  6. Cargo.toml EOF hygiene (no trailing blank lines).
"""

from __future__ import annotations

import argparse
import bisect
from dataclasses import dataclass
import json
from pathlib import Path
import re
import sys
from typing import Any

try:
    import tomllib  # type: ignore[import-not-found]
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 fallback
    tomllib = None  # type: ignore[assignment]


DEFAULT_LIMITS: dict[str, int] = {
    "fn_hard_lines": 120,
    "inline_test_hard_lines": 300,
    "prod_hard_lines": 1200,
    "prod_warn_lines": 800,
}

DEFAULT_SCAN_ROOTS: list[str] = [
    "crates",
    "axon-client-foundation",
]

DEFAULT_FORBIDDEN_FILENAMES: list[str] = [
    "utils.rs",
    "helpers.rs",
    "misc.rs",
    "common.rs",
    "extra.rs",
    "part1.rs",
    "part2.rs",
    "part3.rs",
    "part4.rs",
    "part5.rs",
    "part6.rs",
    "part7.rs",
    "part8.rs",
    "part9.rs",
]

DEFAULT_CRATE_DEPENDENCY_RULES: dict[str, dict[str, list[str]]] = {
    "crates": {
        "axon-core": [],
        "axon-provider": [],
        "axon-router": [],
        "axon-sandbox": [],
        "axon-security": ["axon-core"],
        "axon-store": ["axon-core"],
        "axon-bench": ["axon-security"],
        "axon-monty": ["axon-security"],
        "axon-context": ["axon-bench"],
        "axon-pool": [
            "axon-core",
            "axon-provider",
            "axon-router",
            "axon-security",
            "axon-store",
        ],
        "axon-swarm": [
            "axon-bench",
            "axon-core",
            "axon-security",
            "axon-store",
        ],
        "axon-cli": [
            "axon-bench",
            "axon-context",
            "axon-core",
            "axon-pool",
            "axon-provider",
            "axon-router",
            "axon-security",
            "axon-store",
            "axon-swarm",
        ],
    },
    "axon-client-foundation": {
        "axon-protocol": [],
        "axon-budget": ["axon-protocol"],
        "axon-cache": ["axon-protocol"],
        "axon-ops-adapter": ["axon-protocol"],
        "axon-session": ["axon-protocol"],
    },
}

SKIP_DIRS: frozenset[str] = frozenset({"tests", "benches", "examples", "target"})

MOD_INLINE_RE = re.compile(
    r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+[A-Za-z_][A-Za-z0-9_]*\s*\{"
)
CFG_TEST_RE = re.compile(r"#\[[^\]]*\bcfg\s*\(\s*test\s*\)[^\]]*\]")
ATTR_PREFIX_RE = re.compile(r"^(?:#\[[^\]]*\]\s*)+")
FN_DEF_RE = re.compile(r"(?<![.\w:])fn\s+([A-Za-z_][A-Za-z0-9_]*)\b")


@dataclass(frozen=True)
class LexedLine:
    code: str
    depth_before: int
    depth_after: int
    in_multiline_before: bool


@dataclass(frozen=True)
class LongFn:
    name: str
    start_line: int
    end_line: int
    lines: int


@dataclass(frozen=True)
class FileMetrics:
    rel_path: str
    total_lines: int
    inline_test_lines: int
    prod_lines: int
    long_fns: tuple[LongFn, ...]


def _is_ident_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


def lex_rust_lines(lines: list[str]) -> list[LexedLine]:
    """Lex Rust source lines into code-only text and brace depths.

    Handles regular/byte/c strings with escapes, raw strings (r#"..."#,
    br#"..."#, cr#"..."#), char literals without misclassifying lifetimes,
    // line comments, and nested /* ... */ block comments.
    """
    result: list[LexedLine] = []
    brace_depth = 0
    block_comment_depth = 0
    in_string = False
    raw_string_hashes: int | None = None

    for line in lines:
        depth_before = brace_depth
        in_multiline_before = (
            block_comment_depth > 0 or in_string or raw_string_hashes is not None
        )
        out: list[str] = []
        i = 0
        n = len(line)

        while i < n:
            if block_comment_depth > 0:
                if i + 1 < n and line[i] == "/" and line[i + 1] == "*":
                    block_comment_depth += 1
                    out.append("  ")
                    i += 2
                elif i + 1 < n and line[i] == "*" and line[i + 1] == "/":
                    block_comment_depth -= 1
                    out.append("  ")
                    i += 2
                else:
                    out.append(" ")
                    i += 1
                continue

            if raw_string_hashes is not None:
                if line[i] == '"':
                    hashes = 0
                    j = i + 1
                    while j < n and hashes < raw_string_hashes and line[j] == "#":
                        hashes += 1
                        j += 1
                    if hashes == raw_string_hashes:
                        out.append(" " * (1 + hashes))
                        raw_string_hashes = None
                        i = j
                        continue
                out.append(" ")
                i += 1
                continue

            if in_string:
                if line[i] == "\\" and i + 1 < n:
                    out.append("  ")
                    i += 2
                elif line[i] == '"':
                    in_string = False
                    out.append(" ")
                    i += 1
                else:
                    out.append(" ")
                    i += 1
                continue

            ch = line[i]

            # Line comment
            if ch == "/" and i + 1 < n and line[i + 1] == "/":
                out.append(" " * (n - i))
                break

            # Block comment
            if ch == "/" and i + 1 < n and line[i + 1] == "*":
                block_comment_depth = 1
                out.append("  ")
                i += 2
                continue

            # Raw string literal: r"...", r#"..."#, br#"..."#, cr#"..."#
            if ch in ("r", "b", "c") and (i == 0 or not _is_ident_char(line[i - 1])):
                prefix_end = i
                if ch in ("b", "c") and i + 1 < n and line[i + 1] == "r":
                    prefix_end = i + 1
                elif ch == "r":
                    prefix_end = i
                else:
                    prefix_end = -1

                if prefix_end != -1:
                    j = prefix_end + 1
                    while j < n and line[j] == "#":
                        j += 1
                    if j < n and line[j] == '"':
                        raw_string_hashes = j - (prefix_end + 1)
                        out.append(" " * (j - i + 1))
                        i = j + 1
                        continue

                # Byte or C string literal: b"..." or c"..."
                if ch in ("b", "c") and i + 1 < n and line[i + 1] == '"':
                    in_string = True
                    out.append("  ")
                    i += 2
                    continue

            # Regular string literal
            if ch == '"':
                in_string = True
                out.append(" ")
                i += 1
                continue

            # Char literal vs Rust lifetime ('a, 'static, '_)
            if ch == "'":
                if i + 1 < n and line[i + 1] == "\\":
                    # Escaped char literal: '\'', '\\', '\n', '\x7f', '\u{1234}'
                    j = i + 2
                    if j < n:
                        j += 1
                    while j < n and line[j] != "'":
                        j += 1
                    if j < n and line[j] == "'":
                        out.append(" " * (j - i + 1))
                        i = j + 1
                        continue
                elif i + 2 < n and line[i + 1] != "'" and line[i + 2] == "'":
                    # Single-char literal: 'x' (also handles b'x')
                    out.append("   ")
                    i += 3
                    continue
                # Otherwise lifetime token
                out.append("'")
                i += 1
                continue

            if ch == "{":
                brace_depth += 1
            elif ch == "}":
                brace_depth = max(0, brace_depth - 1)

            out.append(ch)
            i += 1

        result.append(
            LexedLine(
                code="".join(out),
                depth_before=depth_before,
                depth_after=brace_depth,
                in_multiline_before=in_multiline_before,
            )
        )

    return result


def detect_inline_test_blocks(lexed: list[LexedLine]) -> list[tuple[int, int]]:
    """Return inclusive 0-based (start_line, end_line) spans for inline test mods."""
    blocks: list[tuple[int, int]] = []
    pending_cfg_test = False
    attr_start_line = 0
    in_test_block = False
    test_block_start = 0

    for idx, item in enumerate(lexed):
        if in_test_block:
            if item.depth_after == 0:
                blocks.append((test_block_start, idx))
                in_test_block = False
            continue

        if item.depth_before != 0 or item.in_multiline_before:
            pending_cfg_test = False
            continue

        stripped = item.code.strip()

        if pending_cfg_test:
            if not stripped:
                continue
            if MOD_INLINE_RE.match(stripped):
                pending_cfg_test = False
                if item.depth_after == 0:
                    blocks.append((attr_start_line, idx))
                else:
                    in_test_block = True
                    test_block_start = attr_start_line
                continue
            if stripped.startswith("#["):
                remainder = ATTR_PREFIX_RE.sub("", stripped).strip()
                if not remainder:
                    continue
                if MOD_INLINE_RE.match(remainder):
                    pending_cfg_test = False
                    if item.depth_after == 0:
                        blocks.append((attr_start_line, idx))
                    else:
                        in_test_block = True
                        test_block_start = attr_start_line
                    continue
            pending_cfg_test = False
            # Fall through in case this line itself starts a new #[cfg(test)]

        if stripped.startswith("#[") and CFG_TEST_RE.search(stripped):
            attr_start_line = idx
            remainder = ATTR_PREFIX_RE.sub("", stripped).strip()
            if not remainder:
                pending_cfg_test = True
            elif MOD_INLINE_RE.match(remainder):
                if item.depth_after == 0:
                    blocks.append((attr_start_line, idx))
                else:
                    in_test_block = True
                    test_block_start = attr_start_line

    if in_test_block and lexed:
        blocks.append((test_block_start, len(lexed) - 1))

    return blocks


def detect_long_prod_functions(
    lexed: list[LexedLine],
    inline_test_blocks: list[tuple[int, int]],
    fn_hard_lines: int,
) -> list[LongFn]:
    """Detect production functions exceeding fn_hard_lines."""
    is_test_line = [False] * len(lexed)
    for start, end in inline_test_blocks:
        for idx in range(start, end + 1):
            is_test_line[idx] = True

    masked_lines = [
        "" if is_test_line[idx] else item.code for idx, item in enumerate(lexed)
    ]
    joined = "\n".join(masked_lines)

    line_starts: list[int] = [0]
    offset = 0
    for line in masked_lines:
        offset += len(line) + 1
        line_starts.append(offset)

    def offset_to_line(pos: int) -> int:
        # Returns 1-based line number
        return bisect.bisect_right(line_starts, pos)

    long_fns: list[LongFn] = []
    n = len(joined)

    for match in FN_DEF_RE.finditer(joined):
        fn_name = match.group(1)
        start_line = offset_to_line(match.start())

        paren_depth = 0
        bracket_depth = 0
        pos = match.end()
        body_open: int | None = None

        while pos < n:
            ch = joined[pos]
            if ch == "(":
                paren_depth += 1
            elif ch == ")":
                paren_depth = max(0, paren_depth - 1)
            elif ch == "[":
                bracket_depth += 1
            elif ch == "]":
                bracket_depth = max(0, bracket_depth - 1)
            elif paren_depth == 0 and bracket_depth == 0:
                if ch == ";":
                    break
                if ch == "{":
                    body_open = pos
                    break
            pos += 1

        if body_open is None:
            continue

        brace_depth = 1
        pos = body_open + 1
        body_close: int | None = None
        while pos < n:
            ch = joined[pos]
            if ch == "{":
                brace_depth += 1
            elif ch == "}":
                brace_depth -= 1
                if brace_depth == 0:
                    body_close = pos
                    break
            pos += 1

        if body_close is None:
            continue

        end_line = offset_to_line(body_close)
        length = end_line - start_line + 1
        if length > fn_hard_lines:
            long_fns.append(
                LongFn(
                    name=fn_name,
                    start_line=start_line,
                    end_line=end_line,
                    lines=length,
                )
            )

    return long_fns


def analyze_rust_file(
    file_path: Path, rel_path: str, fn_hard_lines: int
) -> FileMetrics:
    text = file_path.read_text(encoding="utf-8")
    lines = text.splitlines()
    total_lines = len(lines)
    lexed = lex_rust_lines(lines)
    inline_blocks = detect_inline_test_blocks(lexed)
    inline_test_lines = sum(end - start + 1 for start, end in inline_blocks)
    prod_lines = total_lines - inline_test_lines
    long_fns = detect_long_prod_functions(lexed, inline_blocks, fn_hard_lines)
    return FileMetrics(
        rel_path=rel_path,
        total_lines=total_lines,
        inline_test_lines=inline_test_lines,
        prod_lines=prod_lines,
        long_fns=tuple(long_fns),
    )


def discover_crates(repo: Path, scan_roots: list[str]) -> list[tuple[str, str, Path]]:
    """Return sorted list of (scan_root, crate_name, crate_dir) with Cargo.toml."""
    found: list[tuple[str, str, Path]] = []
    for root_rel in scan_roots:
        root_dir = repo / root_rel
        if not root_dir.is_dir():
            continue
        for entry in sorted(root_dir.iterdir(), key=lambda p: p.name):
            if not entry.is_dir():
                continue
            if entry.name in SKIP_DIRS:
                continue
            if (entry / "Cargo.toml").is_file():
                found.append((root_rel, entry.name, entry))
    return found


def discover_rust_src_files(
    repo: Path, crates: list[tuple[str, str, Path]]
) -> list[tuple[str, Path]]:
    """Return sorted (rel_posix_path, abs_path) for <scan_root>/<crate>/src/**/*.rs."""
    files: list[tuple[str, Path]] = []
    for _root_rel, _crate_name, crate_dir in crates:
        src_dir = crate_dir / "src"
        if not src_dir.is_dir():
            continue
        for rs_path in src_dir.rglob("*.rs"):
            rel_inside_src = rs_path.relative_to(src_dir)
            if any(part in SKIP_DIRS for part in rel_inside_src.parts[:-1]):
                continue
            rel_posix = rs_path.relative_to(repo).as_posix()
            files.append((rel_posix, rs_path))
    files.sort(key=lambda item: item[0])
    return files


def _parse_cargo_deps_fallback(text: str) -> set[str]:
    """Regex fallback for Python 3.10 when tomllib is unavailable."""
    deps: set[str] = set()
    active_section = False
    section_re = re.compile(r"^\s*\[([^\]]+)\]\s*$")
    key_re = re.compile(
        r'^\s*([A-Za-z0-9_-]+)(?:\.[A-Za-z0-9_-]+)?\s*=(.*)$'
    )
    pkg_re = re.compile(r'package\s*=\s*"([^"]+)"')

    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        sec_match = section_re.match(line)
        if sec_match:
            header = sec_match.group(1).strip()
            parts = [p.strip().strip('"').strip("'") for p in header.split(".")]
            if parts in (["dependencies"], ["build-dependencies"]):
                active_section = True
            elif len(parts) >= 2 and parts[0] in ("dependencies", "build-dependencies"):
                # Sub-table e.g. [dependencies.axon-core]
                active_section = False
                if len(parts) == 2:
                    deps.add(parts[1])
            else:
                active_section = False
            continue

        if active_section:
            m = key_re.match(line)
            if m:
                dep_key = m.group(1)
                rhs = m.group(2)
                pkg_m = pkg_re.search(rhs)
                deps.add(pkg_m.group(1) if pkg_m else dep_key)
    return deps


def parse_cargo_internal_deps(cargo_toml: Path) -> set[str]:
    """Parse internal axon-* dependencies from [dependencies] and [build-dependencies]."""
    text = cargo_toml.read_text(encoding="utf-8")
    raw_deps: set[str] = set()

    if tomllib is not None:
        data = tomllib.loads(text)

        def collect_table(table: Any) -> None:
            if not isinstance(table, dict):
                return
            for key, val in table.items():
                if isinstance(val, dict) and isinstance(val.get("package"), str):
                    raw_deps.add(val["package"])
                else:
                    raw_deps.add(str(key))

        collect_table(data.get("dependencies"))
        collect_table(data.get("build-dependencies"))
    else:  # pragma: no cover - Python 3.10 fallback
        raw_deps = _parse_cargo_deps_fallback(text)

    return {dep for dep in raw_deps if dep.startswith("axon-")}


def find_dependency_cycles(graph: dict[str, list[str]]) -> list[list[str]]:
    """DFS cycle detection across crate dependency graph."""
    # 0 = unvisited, 1 = visiting, 2 = visited
    state: dict[str, int] = {}
    stack: list[str] = []
    cycles: list[list[str]] = []

    def dfs(node: str) -> None:
        state[node] = 1
        stack.append(node)
        for nxt in sorted(graph.get(node, [])):
            nxt_state = state.get(nxt, 0)
            if nxt_state == 1:
                idx = stack.index(nxt)
                cycles.append(stack[idx:] + [nxt])
            elif nxt_state == 0 and nxt in graph:
                dfs(nxt)
        stack.pop()
        state[node] = 2

    for node in sorted(graph):
        if state.get(node, 0) == 0:
            dfs(node)

    return cycles


def check_cargo_eof_hygiene(
    repo: Path, scan_roots: list[str], crates: list[tuple[str, str, Path]]
) -> list[str]:
    """Check root, scan_root, and crate Cargo.toml files for trailing blank lines."""
    cargo_files: list[Path] = []
    root_cargo = repo / "Cargo.toml"
    if root_cargo.is_file():
        cargo_files.append(root_cargo)
    for root_rel in scan_roots:
        candidate = repo / root_rel / "Cargo.toml"
        if candidate.is_file() and candidate not in cargo_files:
            cargo_files.append(candidate)
    for _root_rel, _crate_name, crate_dir in crates:
        candidate = crate_dir / "Cargo.toml"
        if candidate.is_file() and candidate not in cargo_files:
            cargo_files.append(candidate)

    violations: list[str] = []
    for path in sorted(cargo_files, key=lambda p: p.relative_to(repo).as_posix()):
        raw = path.read_text(encoding="utf-8")
        lines = raw.splitlines()
        if lines and lines[-1].strip() == "":
            rel = path.relative_to(repo).as_posix()
            violations.append(
                f"Cargo.toml EOF hygiene: {rel} has trailing blank line(s) at EOF"
            )
    return violations


def format_budget_json(budget: dict[str, Any]) -> str:
    return json.dumps(budget, indent=2, sort_keys=True) + "\n"


def load_budget(budget_path: Path) -> dict[str, Any]:
    return json.loads(budget_path.read_text(encoding="utf-8"))


def build_init_budget(
    repo: Path, existing_budget: dict[str, Any] | None = None
) -> dict[str, Any]:
    limits = dict(DEFAULT_LIMITS)
    scan_roots = list(DEFAULT_SCAN_ROOTS)
    forbidden_filenames = list(DEFAULT_FORBIDDEN_FILENAMES)
    crate_rules = json.loads(json.dumps(DEFAULT_CRATE_DEPENDENCY_RULES))

    if existing_budget:
        if isinstance(existing_budget.get("limits"), dict):
            limits.update(existing_budget["limits"])
        if isinstance(existing_budget.get("scan_roots"), list):
            scan_roots = list(existing_budget["scan_roots"])
        if isinstance(existing_budget.get("forbidden_filenames"), list):
            forbidden_filenames = list(existing_budget["forbidden_filenames"])
        if isinstance(existing_budget.get("crate_dependency_rules"), dict):
            crate_rules = existing_budget["crate_dependency_rules"]

    crates = discover_crates(repo, scan_roots)
    rs_files = discover_rust_src_files(repo, crates)

    prod_ceilings: dict[str, int] = {}
    inline_test_ceilings: dict[str, int] = {}
    long_fn_budgets: dict[str, dict[str, int]] = {}

    for rel, path in rs_files:
        m = analyze_rust_file(path, rel, limits["fn_hard_lines"])
        if m.prod_lines > limits["prod_hard_lines"]:
            prod_ceilings[rel] = m.prod_lines
        if m.inline_test_lines > limits["inline_test_hard_lines"]:
            inline_test_ceilings[rel] = m.inline_test_lines
        if m.long_fns:
            long_fn_budgets[rel] = {
                "count": len(m.long_fns),
                "max_lines": max(fn.lines for fn in m.long_fns),
            }

    return {
        "schema_version": 1,
        "limits": limits,
        "scan_roots": scan_roots,
        "forbidden_filenames": forbidden_filenames,
        "prod_line_ceilings": dict(sorted(prod_ceilings.items())),
        "inline_test_ceilings": dict(sorted(inline_test_ceilings.items())),
        "long_fn_budgets": dict(sorted(long_fn_budgets.items())),
        "crate_dependency_rules": crate_rules,
    }


def tighten_budget(repo: Path, budget: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """Lower or drop ratchet ceilings when files shrink; never raise or add."""
    limits = budget["limits"]
    scan_roots = budget["scan_roots"]
    crates = discover_crates(repo, scan_roots)
    rs_files = discover_rust_src_files(repo, crates)
    metrics_by_rel = {
        rel: analyze_rust_file(path, rel, limits["fn_hard_lines"])
        for rel, path in rs_files
    }

    changes: list[str] = []
    updated = json.loads(json.dumps(budget))

    new_prod: dict[str, int] = {}
    for rel, ceiling in sorted(budget.get("prod_line_ceilings", {}).items()):
        m = metrics_by_rel.get(rel)
        if m is None or m.prod_lines <= limits["prod_hard_lines"]:
            changes.append(f"drop prod_line_ceilings[{rel}] (was {ceiling})")
        elif m.prod_lines < ceiling:
            new_prod[rel] = m.prod_lines
            changes.append(
                f"lower prod_line_ceilings[{rel}]: {ceiling} -> {m.prod_lines}"
            )
        else:
            new_prod[rel] = ceiling
    updated["prod_line_ceilings"] = new_prod

    new_inline: dict[str, int] = {}
    for rel, ceiling in sorted(budget.get("inline_test_ceilings", {}).items()):
        m = metrics_by_rel.get(rel)
        if m is None or m.inline_test_lines <= limits["inline_test_hard_lines"]:
            changes.append(f"drop inline_test_ceilings[{rel}] (was {ceiling})")
        elif m.inline_test_lines < ceiling:
            new_inline[rel] = m.inline_test_lines
            changes.append(
                f"lower inline_test_ceilings[{rel}]: {ceiling} -> {m.inline_test_lines}"
            )
        else:
            new_inline[rel] = ceiling
    updated["inline_test_ceilings"] = new_inline

    new_long_fn: dict[str, dict[str, int]] = {}
    for rel, entry in sorted(budget.get("long_fn_budgets", {}).items()):
        m = metrics_by_rel.get(rel)
        old_count = int(entry["count"])
        old_max = int(entry["max_lines"])
        if m is None or not m.long_fns:
            changes.append(
                f"drop long_fn_budgets[{rel}] (was count={old_count}, max_lines={old_max})"
            )
        else:
            actual_count = len(m.long_fns)
            actual_max = max(fn.lines for fn in m.long_fns)
            tight_count = min(old_count, actual_count)
            tight_max = min(old_max, actual_max)
            new_long_fn[rel] = {"count": tight_count, "max_lines": tight_max}
            if tight_count < old_count or tight_max < old_max:
                changes.append(
                    f"lower long_fn_budgets[{rel}]: ({old_count}, {old_max}) -> ({tight_count}, {tight_max})"
                )
    updated["long_fn_budgets"] = new_long_fn

    return updated, changes


def evaluate_repo(repo: Path, budget: dict[str, Any]) -> dict[str, Any]:
    limits = budget["limits"]
    scan_roots: list[str] = budget["scan_roots"]
    forbidden_set = set(budget.get("forbidden_filenames", []))
    prod_ceilings: dict[str, int] = budget.get("prod_line_ceilings", {})
    inline_ceilings: dict[str, int] = budget.get("inline_test_ceilings", {})
    long_fn_budgets: dict[str, dict[str, int]] = budget.get("long_fn_budgets", {})
    crate_rules: dict[str, dict[str, list[str]]] = budget.get(
        "crate_dependency_rules", {}
    )

    crates = discover_crates(repo, scan_roots)
    rs_files = discover_rust_src_files(repo, crates)

    violations: list[str] = []
    soft_warnings: list[str] = []
    ratchet_warnings: list[str] = []
    all_metrics: list[FileMetrics] = []
    metrics_by_rel: dict[str, FileMetrics] = {}

    for rel, path in rs_files:
        m = analyze_rust_file(path, rel, limits["fn_hard_lines"])
        all_metrics.append(m)
        metrics_by_rel[rel] = m

        # Check 1: Production line ceiling
        eff_prod_ceiling = prod_ceilings.get(rel, limits["prod_hard_lines"])
        if m.prod_lines > eff_prod_ceiling:
            violations.append(
                f"prod_lines: {rel} has {m.prod_lines} prod lines (ceiling {eff_prod_ceiling})"
            )
        elif m.prod_lines > limits["prod_warn_lines"]:
            soft_warnings.append(
                f"prod_lines_warn: {rel} has {m.prod_lines} prod lines "
                f"(warn > {limits['prod_warn_lines']}, ceiling {eff_prod_ceiling})"
            )

        # Check 2: Inline test line ceiling
        eff_inline_ceiling = inline_ceilings.get(rel, limits["inline_test_hard_lines"])
        if m.inline_test_lines > eff_inline_ceiling:
            violations.append(
                f"inline_test_lines: {rel} has {m.inline_test_lines} inline test lines "
                f"(ceiling {eff_inline_ceiling})"
            )

        # Check 3: Production function length budget
        fn_budget = long_fn_budgets.get(rel, {"count": 0, "max_lines": 0})
        actual_count = len(m.long_fns)
        actual_max = max((fn.lines for fn in m.long_fns), default=0)
        if actual_count > int(fn_budget["count"]) or actual_max > int(
            fn_budget["max_lines"]
        ):
            offenders = ", ".join(
                f"{fn.name}({fn.lines}L@L{fn.start_line})" for fn in m.long_fns
            )
            violations.append(
                f"long_fn: {rel} has {actual_count} fn(s) > {limits['fn_hard_lines']} lines "
                f"(max {actual_max}L; budget count={fn_budget['count']}, max_lines={fn_budget['max_lines']}): "
                f"{offenders}"
            )

        # Check 4: Forbidden filenames
        if path.name in forbidden_set:
            violations.append(
                f"forbidden_filename: {rel} uses forbidden basename '{path.name}'"
            )

    # Stale / shrunk ratchet warnings (never fail CI)
    for rel, ceiling in sorted(prod_ceilings.items()):
        m = metrics_by_rel.get(rel)
        if m is None:
            ratchet_warnings.append(
                f"stale prod_line_ceilings[{rel}]={ceiling} (file removed)"
            )
        elif m.prod_lines < ceiling:
            ratchet_warnings.append(
                f"shrunk prod_line_ceilings[{rel}]: {m.prod_lines} < {ceiling}"
            )

    for rel, ceiling in sorted(inline_ceilings.items()):
        m = metrics_by_rel.get(rel)
        if m is None:
            ratchet_warnings.append(
                f"stale inline_test_ceilings[{rel}]={ceiling} (file removed)"
            )
        elif m.inline_test_lines < ceiling:
            ratchet_warnings.append(
                f"shrunk inline_test_ceilings[{rel}]: {m.inline_test_lines} < {ceiling}"
            )

    for rel, entry in sorted(long_fn_budgets.items()):
        m = metrics_by_rel.get(rel)
        if m is None:
            ratchet_warnings.append(
                f"stale long_fn_budgets[{rel}] (file removed)"
            )
        else:
            actual_count = len(m.long_fns)
            actual_max = max((fn.lines for fn in m.long_fns), default=0)
            if actual_count < int(entry["count"]) or actual_max < int(
                entry["max_lines"]
            ):
                ratchet_warnings.append(
                    f"shrunk long_fn_budgets[{rel}]: ({actual_count}, {actual_max}) "
                    f"< ({entry['count']}, {entry['max_lines']})"
                )

    # Check 5: Crate dependency DAG
    crates_by_root: dict[str, set[str]] = {r: set() for r in scan_roots}
    dep_graph: dict[str, list[str]] = {}
    for root_rel, crate_name, _crate_dir in crates:
        crates_by_root.setdefault(root_rel, set()).add(crate_name)

    main_crates_set = crates_by_root.get("crates", set()) | set(
        crate_rules.get("crates", {}).keys()
    )

    for root_rel, crate_name, crate_dir in crates:
        if not crate_name.startswith("axon-"):
            continue
        deps = sorted(parse_cargo_internal_deps(crate_dir / "Cargo.toml"))
        dep_graph[crate_name] = deps
        root_rules = crate_rules.get(root_rel, {})

        if crate_name not in root_rules:
            violations.append(
                f"crate_dag: undeclared crate '{crate_name}' under '{root_rel}' "
                f"(add to crate_dependency_rules.{root_rel})"
            )
            allowed: set[str] = set()
        else:
            allowed = set(root_rules[crate_name])

        for dep in deps:
            if root_rel == "axon-client-foundation" and dep in main_crates_set:
                violations.append(
                    f"crate_dag: cross-workspace dependency forbidden: "
                    f"axon-client-foundation/{crate_name} -> crates/{dep}"
                )
            if crate_name in root_rules and dep not in allowed:
                violations.append(
                    f"crate_dag: disallowed dependency {root_rel}/{crate_name} -> {dep} "
                    f"(allowed: {sorted(allowed)})"
                )

    for cycle in find_dependency_cycles(dep_graph):
        violations.append(f"crate_dag: dependency cycle detected: {' -> '.join(cycle)}")

    # Check 6: Cargo.toml EOF hygiene
    violations.extend(check_cargo_eof_hygiene(repo, scan_roots, crates))

    return {
        "ok": len(violations) == 0,
        "summary": {
            "crates_scanned": len(crates),
            "rs_files_scanned": len(all_metrics),
            "prod_line_ceilings_count": len(prod_ceilings),
            "inline_test_ceilings_count": len(inline_ceilings),
            "long_fn_budgets_count": len(long_fn_budgets),
            "violations_count": len(violations),
            "soft_warnings_count": len(soft_warnings),
            "ratchet_warnings_count": len(ratchet_warnings),
        },
        "violations": violations,
        "soft_warnings": soft_warnings,
        "ratchet_warnings": ratchet_warnings,
        "files": [
            {
                "path": m.rel_path,
                "total_lines": m.total_lines,
                "prod_lines": m.prod_lines,
                "inline_test_lines": m.inline_test_lines,
                "long_fns": [
                    {
                        "name": fn.name,
                        "start_line": fn.start_line,
                        "end_line": fn.end_line,
                        "lines": fn.lines,
                    }
                    for fn in m.long_fns
                ],
            }
            for m in all_metrics
        ],
    }


def print_human_report(result: dict[str, Any], verbose: bool) -> None:
    s = result["summary"]
    status = "PASS" if result["ok"] else "FAIL"
    print(
        f"[{status}] Code health check: {s['rs_files_scanned']} .rs files across "
        f"{s['crates_scanned']} crates | "
        f"ratchets: prod={s['prod_line_ceilings_count']}, "
        f"inline_test={s['inline_test_ceilings_count']}, "
        f"long_fn={s['long_fn_budgets_count']} | "
        f"violations={s['violations_count']}, "
        f"soft_warns={s['soft_warnings_count']}, "
        f"ratchet_warns={s['ratchet_warnings_count']}"
    )

    if result["violations"]:
        print("\nHard Violations:")
        for v in result["violations"]:
            print(f"  - {v}")

    if verbose:
        if result["soft_warnings"]:
            print("\nSoft Warnings (prod_lines > prod_warn_lines):")
            for w in result["soft_warnings"]:
                print(f"  - {w}")
        if result["ratchet_warnings"]:
            print("\nRatchet Tightening Opportunities (run --tighten):")
            for w in result["ratchet_warnings"]:
                print(f"  - {w}")
        top_prod = sorted(
            result["files"], key=lambda item: item["prod_lines"], reverse=True
        )[:10]
        if top_prod:
            print("\nTop 10 Largest Production Files:")
            for item in top_prod:
                print(
                    f"  - {item['path']}: prod={item['prod_lines']}L, "
                    f"inline_test={item['inline_test_lines']}L, "
                    f"total={item['total_lines']}L, "
                    f"long_fns={len(item['long_fns'])}"
                )


def main(argv: list[str] | None = None) -> int:
    default_repo = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description="Axon anti-monolith maintainability gate."
    )
    parser.add_argument(
        "--repo",
        type=Path,
        default=default_repo,
        help="Repository root directory (default: parent of scripts/).",
    )
    parser.add_argument(
        "--budget",
        type=Path,
        default=None,
        help="Path to file_budget.json (default: <repo>/scripts/file_budget.json).",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Run maintainability gate checks (default mode).",
    )
    parser.add_argument(
        "--report",
        action="store_true",
        help="Print detailed report including soft warnings and ratchet opportunities.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit machine-readable JSON report to stdout.",
    )
    parser.add_argument(
        "--init",
        action="store_true",
        help="Generate or refresh file_budget.json from current repository baseline.",
    )
    parser.add_argument(
        "--tighten",
        action="store_true",
        help="Lower or drop ratchet ceilings when files shrink (never raises).",
    )
    args = parser.parse_args(argv)

    repo = args.repo.resolve()
    budget_path = (
        args.budget.resolve()
        if args.budget is not None
        else (repo / "scripts" / "file_budget.json")
    )

    if args.init:
        existing = load_budget(budget_path) if budget_path.is_file() else None
        budget = build_init_budget(repo, existing_budget=existing)
        budget_path.parent.mkdir(parents=True, exist_ok=True)
        budget_path.write_text(format_budget_json(budget), encoding="utf-8", newline="\n")
        print(
            f"Initialized {budget_path.relative_to(repo).as_posix() if budget_path.is_relative_to(repo) else budget_path}: "
            f"prod_line_ceilings={len(budget['prod_line_ceilings'])}, "
            f"inline_test_ceilings={len(budget['inline_test_ceilings'])}, "
            f"long_fn_budgets={len(budget['long_fn_budgets'])}"
        )
        return 0

    if not budget_path.is_file():
        print(
            f"ERROR: budget file not found: {budget_path} (run with --init first)",
            file=sys.stderr,
        )
        return 1

    budget = load_budget(budget_path)

    if args.tighten:
        updated, changes = tighten_budget(repo, budget)
        budget_path.write_text(
            format_budget_json(updated), encoding="utf-8", newline="\n"
        )
        if changes:
            print(f"Tightened {len(changes)} ratchet entr(y/ies):")
            for c in changes:
                print(f"  - {c}")
        else:
            print("No ratchet entries could be tightened.")
        return 0

    result = evaluate_repo(repo, budget)
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print_human_report(result, verbose=args.report)

    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
