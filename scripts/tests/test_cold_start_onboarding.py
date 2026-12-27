#!/usr/bin/env python3
"""Stdlib-only automated acceptance suite for AXON external cold-start onboarding.

Verifies `docs/QUICKSTART-EXTERNAL.md`, `scripts/install.sh`, `scripts/install.ps1`,
and (when a binary is available) isolated runtime CLI checks without ever touching
the user's real `~/.axon-rs`, live `:4771` daemon, or any commercial API.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import unittest
import zipfile


REPO_ROOT = Path(__file__).resolve().parents[2]
QUICKSTART_MD = REPO_ROOT / "docs" / "QUICKSTART-EXTERNAL.md"
INSTALL_SH = REPO_ROOT / "scripts" / "install.sh"
INSTALL_PS1 = REPO_ROOT / "scripts" / "install.ps1"
CARGO_TOML = REPO_ROOT / "Cargo.toml"
CONFIG_RS = REPO_ROOT / "crates" / "axon-pool-transport" / "src" / "config.rs"
CLI_MAIN_RS = REPO_ROOT / "crates" / "axon-cli" / "src" / "main.rs"
CLI_POOL_RS = REPO_ROOT / "crates" / "axon-cli" / "src" / "pool_cmd.rs"
CLI_DAEMON_RS = REPO_ROOT / "crates" / "axon-cli" / "src" / "daemon_cmd.rs"
CLI_HARNESS_RS = REPO_ROOT / "crates" / "axon-cli" / "src" / "harness" / "mod.rs"

SECRET_ENV_VARS = (
    "DEEPSEEK_API_KEY",
    "OPENAI_API_KEY",
    "OPENROUTER_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "ANTHROPIC_API_KEY",
    "XAI_API_KEY",
    "GROK_API_KEY",
    "LLM_API_KEY",
    "AXON_MCP_TOKEN",
    "AXON_AUDIT_CTRL_API_KEY",
    "AXON_AUDIT_TREAT_API_KEY",
)


def make_isolated_env(tmp_dir: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    """Create a clean isolated environment mimicking a fresh external user."""
    env = os.environ.copy()
    home = tmp_dir / "home"
    appdata = tmp_dir / "appdata"
    localappdata = tmp_dir / "localappdata"
    xdg_config = tmp_dir / "xdg-config"
    xdg_data = tmp_dir / "xdg-data"
    xdg_cache = tmp_dir / "xdg-cache"
    tmp_sub = tmp_dir / "tmp"
    axon_home = home / ".axon-rs"
    for d in (home, appdata, localappdata, xdg_config, xdg_data, xdg_cache, tmp_sub, axon_home):
        d.mkdir(parents=True, exist_ok=True)

    env["HOME"] = str(home)
    env["USERPROFILE"] = str(home)
    env["APPDATA"] = str(appdata)
    env["LOCALAPPDATA"] = str(localappdata)
    env["XDG_CONFIG_HOME"] = str(xdg_config)
    env["XDG_DATA_HOME"] = str(xdg_data)
    env["XDG_CACHE_HOME"] = str(xdg_cache)
    env["TMP"] = str(tmp_sub)
    env["TEMP"] = str(tmp_sub)
    env["TMPDIR"] = str(tmp_sub)
    env["AXON_HOME"] = str(axon_home)
    env["PYTHONDONTWRITEBYTECODE"] = "1"

    for key in SECRET_ENV_VARS:
        env.pop(key, None)
    if extra:
        env.update(extra)
    return env


def find_posix_sh() -> str | None:
    if os.name == "nt":
        for candidate in (
            r"C:\Program Files\Git\bin\sh.exe",
            r"C:\Program Files\Git\usr\bin\sh.exe",
        ):
            if Path(candidate).is_file():
                return candidate
    found = shutil.which("sh")
    if found and os.name == "nt" and "system32" in found.lower():
        return None
    return found


def find_pwsh() -> str | None:
    for candidate in ("pwsh", "powershell"):
        found = shutil.which(candidate)
        if found:
            return found
    return None


def to_posix_path(path: Path, sh_bin: str, env: dict[str, str] | None = None) -> str:
    if os.name != "nt":
        return str(path)
    proc = subprocess.run(
        [sh_bin, "-c", 'cygpath -u "$1"', "--", str(path)],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def write_lf_copy(src: Path, dst: Path) -> Path:
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_bytes(src.read_bytes().replace(b"\r\n", b"\n"))
    return dst


def resolve_axon_binary() -> tuple[Path | None, str]:
    """Locate an existing axon binary strictly read-only without building."""
    exe_name = "axon.exe" if os.name == "nt" else "axon"
    override = os.environ.get("AXON_COLD_START_BIN", "").strip()
    if override:
        p = Path(override)
        if p.is_file():
            return p, "env:AXON_COLD_START_BIN"
        return None, f"env:AXON_COLD_START_BIN(missing:{override})"

    for profile in ("release", "debug"):
        cand = REPO_ROOT / "target" / profile / exe_name
        if cand.is_file():
            return cand, f"worktree:target/{profile}"

    try:
        proc = subprocess.run(
            ["git", "rev-parse", "--git-common-dir"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        common_raw = proc.stdout.strip()
        common_path = Path(common_raw)
        if not common_path.is_absolute():
            common_path = (REPO_ROOT / common_path).resolve()
        else:
            common_path = common_path.resolve()
        main_root = common_path.parent
        for profile in ("release", "debug"):
            cand = main_root / "target" / profile / exe_name
            if cand.is_file():
                return cand, f"git-common-dir:target/{profile}"
    except Exception:
        pass

    return None, "not_found"


def make_mock_axon_tar_gz(archive_path: Path, stage_name: str) -> str:
    mock_script = (
        "#!/bin/sh\n"
        'if [ "$1" = "version" ]; then\n'
        '  printf \'{"version":"0.2.1","gitStatus":"clean","binarySha256":"%s"}\\n\' '
        "'0000000000000000000000000000000000000000000000000000000000000000'\n"
        "  exit 0\n"
        "fi\n"
        'if [ "$1" = "doctor" ]; then\n'
        '  printf \'{"host":{"os":"linux"},"l0CommandGuard":{"ok":true}}\\n\'\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n"
    ).encode("utf-8")

    with tarfile.open(archive_path, "w:gz") as tf:
        info = tarfile.TarInfo(name=f"{stage_name}/axon")
        info.size = len(mock_script)
        info.mode = 0o755
        tf.addfile(info, io.BytesIO(mock_script))
    return hashlib.sha256(archive_path.read_bytes()).hexdigest()


def make_tampered_copy(src: Path, dst: Path) -> None:
    raw = bytearray(src.read_bytes())
    raw[-1] ^= 0xFF
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_bytes(bytes(raw))


def parse_fenced_blocks(markdown_text: str) -> list[tuple[str, str]]:
    """Return list of (lang, content) tuples for fenced code blocks."""
    blocks: list[tuple[str, str]] = []
    pattern = re.compile(r"```([a-zA-Z0-9_-]*)\r?\n(.*?)```", re.DOTALL)
    for match in pattern.finditer(markdown_text):
        blocks.append((match.group(1).strip().lower(), match.group(2)))
    return blocks


def parse_relative_md_links(markdown_text: str) -> list[str]:
    links: list[str] = []
    for match in re.finditer(r"\[[^\]]+\]\(([^)]+)\)", markdown_text):
        target = match.group(1).strip()
        if not target or target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        clean = target.split("#", 1)[0]
        if clean:
            links.append(clean)
    return links


def extract_rust_string_array(src: str, const_name: str) -> list[str]:
    match = re.search(rf"const\s+{re.escape(const_name)}\s*:\s*&\[&str\]\s*=\s*&\[(.*?)\];", src, re.DOTALL)
    if not match:
        raise AssertionError(f"Could not find Rust const array `{const_name}` in config.rs")
    return re.findall(r'"([^"]+)"', match.group(1))


def extract_rust_struct_fields(src: str, struct_name: str) -> set[str]:
    match = re.search(rf"pub\s+struct\s+{re.escape(struct_name)}\s*\{{(.*?)\n\}}", src, re.DOTALL)
    if not match:
        raise AssertionError(f"Could not find Rust struct `{struct_name}` in config.rs")
    body = match.group(1)
    return set(re.findall(r"^\s*pub\s+([a-zA-Z_][a-zA-Z0-9_]*)\s*:", body, re.MULTILINE))


def _snake_to_kebab(name: str) -> str:
    return name.replace("_", "-")


def _extract_brace_block(src: str, start_brace_idx: int) -> str:
    depth = 0
    for idx in range(start_brace_idx, len(src)):
        ch = src[idx]
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return src[start_brace_idx + 1 : idx]
    raise AssertionError("Unmatched brace while parsing Rust source")


def _extract_flags_from_block(block: str) -> set[str]:
    flags: set[str] = set()
    lines = block.splitlines()
    pending_arg_lines: list[str] = []
    in_arg = False

    def flush_arg(arg_text: str, field_name: str) -> None:
        m_long = re.search(r'\blong\s*=\s*"([^"]+)"', arg_text)
        if m_long:
            flags.add(f"--{m_long.group(1)}")
        elif re.search(r"\blong\b", arg_text):
            flags.add(f"--{_snake_to_kebab(field_name)}")

    for raw in lines:
        line = raw.strip()
        if not line or line.startswith("//"):
            continue
        if line.startswith("#[arg("):
            in_arg = True
            pending_arg_lines = [line]
            if line.endswith(")]"):
                in_arg = False
            continue
        if in_arg:
            pending_arg_lines.append(line)
            if line.endswith(")]"):
                in_arg = False
            continue
        if line.startswith("#["):
            continue
        m_field = re.match(r"(?:pub(?:\([^)]*\))?\s+)?([a-zA-Z_][a-zA-Z0-9_]*)\s*:", line)
        if m_field and pending_arg_lines:
            flush_arg(" ".join(pending_arg_lines), m_field.group(1))
            pending_arg_lines = []
    return flags


def _parse_clap_enum_variants(src: str, enum_name: str) -> dict[str, set[str]]:
    match = re.search(rf"enum\s+{re.escape(enum_name)}\s*\{{", src)
    if not match:
        raise AssertionError(f"Could not find clap enum `{enum_name}`")
    body = _extract_brace_block(src, match.end() - 1)
    variants: dict[str, set[str]] = {}
    i = 0
    length = len(body)
    while i < length:
        m = re.search(r"([A-Z][a-zA-Z0-9]*)\s*\{", body[i:])
        if not m:
            break
        vname = m.group(1)
        brace_pos = i + m.end() - 1
        vblock = _extract_brace_block(body, brace_pos)
        kebab = re.sub(r"(?<!^)(?=[A-Z])", "-", vname).lower()
        variants[kebab] = _extract_flags_from_block(vblock)
        i = brace_pos + len(vblock) + 2
    return variants


def _parse_clap_struct_flags(src: str, struct_name: str) -> set[str]:
    match = re.search(rf"struct\s+{re.escape(struct_name)}\s*\{{", src)
    if not match:
        raise AssertionError(f"Could not find clap struct `{struct_name}`")
    body = _extract_brace_block(src, match.end() - 1)
    return _extract_flags_from_block(body)


def load_cli_contract() -> dict[str, dict[str, set[str]]]:
    """Parse real CLI commands, subcommands, and --flags from Rust clap sources."""
    main_src = CLI_MAIN_RS.read_text(encoding="utf-8")
    pool_src = CLI_POOL_RS.read_text(encoding="utf-8")
    daemon_src = CLI_DAEMON_RS.read_text(encoding="utf-8")
    harness_src = CLI_HARNESS_RS.read_text(encoding="utf-8")

    top_variants = _parse_clap_enum_variants(main_src, "Commands")
    pool_subs = _parse_clap_enum_variants(pool_src, "PoolAction")
    daemon_subs = _parse_clap_enum_variants(daemon_src, "DaemonAction")
    mcp_flags = _parse_clap_struct_flags(harness_src, "Options")

    contract: dict[str, dict[str, set[str]]] = {}
    for cmd, flags in top_variants.items():
        contract[cmd] = {"": flags}
    contract["mcp"] = {"": mcp_flags}
    contract["pool"] = pool_subs
    contract["daemon"] = daemon_subs
    return contract


def _tokenize_command(line: str) -> list[str]:
    tokens: list[str] = []
    current: list[str] = []
    quote: str | None = None
    i = 0
    while i < len(line):
        ch = line[i]
        if quote:
            if ch == "\\" and quote == '"' and i + 1 < len(line):
                current.append(line[i + 1])
                i += 2
                continue
            if ch == quote:
                quote = None
            else:
                current.append(ch)
            i += 1
            continue
        if ch in ('"', "'"):
            quote = ch
            i += 1
            continue
        if ch.isspace():
            if current:
                tokens.append("".join(current))
                current = []
            i += 1
            continue
        current.append(ch)
        i += 1
    if current:
        tokens.append("".join(current))
    return tokens


def extract_axon_cli_invocations(markdown_text: str) -> list[dict[str, object]]:
    """Extract `axon ...` command invocations from shell/powershell code blocks."""
    invocations: list[dict[str, object]] = []
    for lang, content in parse_fenced_blocks(markdown_text):
        if lang not in ("sh", "bash", "shell", "powershell", "pwsh"):
            continue
        joined_lines: list[str] = []
        buf = ""
        for raw in content.splitlines():
            stripped = raw.strip()
            if not stripped or stripped.startswith("#"):
                if buf:
                    joined_lines.append(buf)
                    buf = ""
                continue
            if stripped.endswith("\\") or stripped.endswith("`"):
                buf = (buf + " " + stripped[:-1].strip()).strip()
            else:
                buf = (buf + " " + stripped).strip()
                joined_lines.append(buf)
                buf = ""
        if buf:
            joined_lines.append(buf)

        for cmd_line in joined_lines:
            if not re.match(r"^axon\s+", cmd_line):
                continue
            tokens = _tokenize_command(cmd_line)
            if len(tokens) < 2 or tokens[0] != "axon":
                continue
            command = tokens[1]
            subcommand = ""
            rest_idx = 2
            if command in ("pool", "daemon", "route", "bench", "context", "swarm"):
                if rest_idx < len(tokens) and not tokens[rest_idx].startswith("-"):
                    subcommand = tokens[rest_idx]
                    rest_idx += 1
            flags = [tok.split("=", 1)[0] for tok in tokens[rest_idx:] if tok.startswith("--")]
            invocations.append(
                {
                    "raw": cmd_line,
                    "command": command,
                    "subcommand": subcommand,
                    "flags": flags,
                }
            )
    return invocations


def extract_quickstart_pool_toml(markdown_text: str) -> str:
    for lang, content in parse_fenced_blocks(markdown_text):
        if lang == "toml" and "schema_version" in content and "[[endpoints]]" in content:
            return content
    raise AssertionError("No pool.toml example block found in docs/QUICKSTART-EXTERNAL.md")


def extract_quickstart_dispatch_json(markdown_text: str) -> dict[str, object]:
    for lang, content in parse_fenced_blocks(markdown_text):
        if lang == "json" and '"ownedFiles"' in content:
            return json.loads(content)
    raise AssertionError("No axon_dispatch JSON example block found in docs/QUICKSTART-EXTERNAL.md")


def extract_cargo_workspace_version() -> str:
    data = tomllib.loads(CARGO_TOML.read_text(encoding="utf-8"))
    return str(data["workspace"]["package"]["version"])


def build_cold_start_summary() -> dict[str, object]:
    """Audit mandatory external cold-start steps and concrete friction points."""
    doc_text = QUICKSTART_MD.read_text(encoding="utf-8")
    main_src = CLI_MAIN_RS.read_text(encoding="utf-8")
    cargo_ver = extract_cargo_workspace_version()

    section_headings = re.findall(r"^##\s+(.+)$", doc_text, re.MULTILINE)
    cli_invocations = extract_axon_cli_invocations(doc_text)
    bin_path, bin_source = resolve_axon_binary()

    mandatory_steps = [
        "1. Install prebuilt archive via scripts/install.ps1 (Windows) or scripts/install.sh (macOS/Linux) with SHA256SUMS.txt verification",
        "2. Verify install self-checks: `axon version --json` and `axon doctor --json`",
        "3. Export commercial API key environment variable(s) matching allowlist (`DEEPSEEK_API_KEY`, `OPENAI_API_KEY`, etc.)",
        "4. Create `~/.axon-rs/pool.toml` (`schema_version = 1`) with secret-free endpoint definitions",
        "5. Check slot detection with `axon pool status --json`",
        "6. Run first read-only call with explicit `--max-cost-tier paid_low` via `axon pool dispatch`",
        "7. Start local loopback daemon (`axon daemon start --port 4771 --allow-writer --no-probe --json`)",
        "8. Generate MCP config (`axon mcp --workspace . --pool-port 4771 --allow-writer --config`) and attach to host",
        "9. Execute isolated worktree write task (`axon_status` -> `axon_dispatch` -> `axon_job_status` -> diff review -> `axon_apply_worktree`) and stop daemon",
    ]

    friction_points: list[dict[str, str]] = []
    if "WINDOWS_CERTIFICATE" in doc_text:
        friction_points.append(
            {
                "id": "windows-unsigned-smartscreen",
                "severity": "medium",
                "detail": "Windows binary is unsigned until WINDOWS_CERTIFICATE secret is configured; SmartScreen warning may appear.",
            }
        )
    if "com.apple.quarantine" in doc_text:
        friction_points.append(
            {
                "id": "macos-gatekeeper-quarantine",
                "severity": "medium",
                "detail": "Manual browser download on macOS requires SHA-256 verification and `xattr -d com.apple.quarantine`.",
            }
        )
    friction_points.append(
        {
            "id": "api-key-env-allowlist",
            "severity": "medium",
            "detail": "External users must supply commercial API keys via allowlisted env var prefixes/suffixes (e.g. DEEPSEEK_API_KEY, OPENAI_API_KEY).",
        }
    )
    if "free_pool" in doc_text and "paid_low" in doc_text:
        friction_points.append(
            {
                "id": "dispatch-default-free-pool-tier",
                "severity": "medium",
                "detail": "`axon pool dispatch` defaults `--max-cost-tier` to `free_pool` even when `pool.toml` sets `default_cost_tier = \"paid_low\"`, requiring explicit CLI flag.",
            }
        )
    doc_versions = sorted(set(re.findall(r"axon-v(\d+\.\d+\.\d+)-", doc_text)))
    if len(doc_versions) > 1 or (doc_versions and cargo_ver not in doc_versions):
        friction_points.append(
            {
                "id": "quickstart-archive-version-drift",
                "severity": "low",
                "detail": f"QUICKSTART-EXTERNAL.md mixes offline archive version examples {doc_versions} (Cargo.toml workspace version is {cargo_ver}).",
            }
        )
    about_match = re.search(r'about\s*=\s*"([^"]+)"', main_src)
    if about_match and f"v{cargo_ver}" not in about_match.group(1) and cargo_ver not in about_match.group(1):
        friction_points.append(
            {
                "id": "cli-about-version-drift",
                "severity": "low",
                "detail": f"crates/axon-cli/src/main.rs about string says `{about_match.group(1)}` while Cargo.toml is `{cargo_ver}`.",
            }
        )
    friction_points.append(
        {
            "id": "external-tool-prerequisites",
            "severity": "low",
            "detail": "Requires Git and platform shell tooling (PowerShell 5.1+/7+ on Windows; curl/wget, tar, sha256sum/shasum/openssl on Unix).",
        }
    )

    return {
        "doc": "docs/QUICKSTART-EXTERNAL.md",
        "cargoVersion": cargo_ver,
        "sectionsFound": section_headings,
        "mandatoryStepCount": len(mandatory_steps),
        "mandatorySteps": mandatory_steps,
        "cliCommandsChecked": len(cli_invocations),
        "cliCommands": [str(item["raw"]) for item in cli_invocations],
        "runtimeBinary": {
            "available": bin_path is not None,
            "source": bin_source,
            "path": str(bin_path) if bin_path else None,
        },
        "frictionPointCount": len(friction_points),
        "frictionPoints": friction_points,
    }


class ColdStartOnboardingTests(unittest.TestCase):
    def test_quickstart_links_and_pool_toml_schema_and_env_allowlist(self) -> None:
        doc_text = QUICKSTART_MD.read_text(encoding="utf-8")
        config_src = CONFIG_RS.read_text(encoding="utf-8")

        links = parse_relative_md_links(doc_text)
        self.assertGreaterEqual(len(links), 3, "Expected documentation links in QUICKSTART-EXTERNAL.md")
        for rel in links:
            target = (QUICKSTART_MD.parent / rel).resolve()
            self.assertTrue(target.exists(), f"Broken relative link in QUICKSTART-EXTERNAL.md: {rel} -> {target}")

        allowed_prefixes = extract_rust_string_array(config_src, "ALLOWED_ENV_PREFIXES")
        allowed_suffixes = extract_rust_string_array(config_src, "ALLOWED_ENV_SUFFIXES")
        policy_fields = extract_rust_struct_fields(config_src, "PoolPolicy")
        endpoint_fields = extract_rust_struct_fields(config_src, "EndpointConfig")

        pool_toml_text = extract_quickstart_pool_toml(doc_text)
        parsed = tomllib.loads(pool_toml_text)
        self.assertEqual(parsed.get("schema_version"), 1)
        self.assertNotRegex(pool_toml_text, r"sk-[A-Za-z0-9]{10,}", "pool.toml example must stay secret-free")

        policy = parsed.get("policy", {})
        self.assertIsInstance(policy, dict)
        unknown_policy_keys = set(policy.keys()) - policy_fields
        self.assertEqual(unknown_policy_keys, set(), f"Unknown [policy] keys vs config.rs: {unknown_policy_keys}")

        endpoints = parsed.get("endpoints", [])
        self.assertEqual(len(endpoints), 2, "Expected 2 example endpoints in QUICKSTART-EXTERNAL.md")
        for ep in endpoints:
            unknown_ep_keys = set(ep.keys()) - endpoint_fields
            self.assertEqual(unknown_ep_keys, set(), f"Unknown [[endpoints]] keys vs config.rs: {unknown_ep_keys}")
            env_name = ep.get("api_key_env", "")
            self.assertTrue(
                any(env_name.startswith(p) for p in allowed_prefixes),
                f"api_key_env `{env_name}` missing allowed prefix {allowed_prefixes}",
            )
            self.assertTrue(
                any(env_name.endswith(s) for s in allowed_suffixes),
                f"api_key_env `{env_name}` missing allowed suffix {allowed_suffixes}",
            )
            self.assertTrue(str(ep.get("base_url", "")).startswith("https://"))

    def test_quickstart_cli_commands_and_mcp_json_match_source_contract(self) -> None:
        doc_text = QUICKSTART_MD.read_text(encoding="utf-8")
        self.assertTrue(INSTALL_PS1.is_file(), "Missing scripts/install.ps1 referenced by quickstart")
        self.assertTrue(INSTALL_SH.is_file(), "Missing scripts/install.sh referenced by quickstart")

        contract = load_cli_contract()
        invocations = extract_axon_cli_invocations(doc_text)
        self.assertGreaterEqual(len(invocations), 6, "Expected at least 6 axon CLI examples in quickstart")

        for inv in invocations:
            cmd = str(inv["command"])
            sub = str(inv["subcommand"])
            flags = list(inv["flags"])
            with self.subTest(raw=inv["raw"]):
                self.assertIn(cmd, contract, f"Unknown CLI command `{cmd}` in: {inv['raw']}")
                self.assertIn(sub, contract[cmd], f"Unknown subcommand `{cmd} {sub}` in: {inv['raw']}")
                allowed_flags = contract[cmd][sub]
                for flag in flags:
                    self.assertIn(
                        flag,
                        allowed_flags,
                        f"Unknown flag `{flag}` for `axon {cmd} {sub}` (allowed: {sorted(allowed_flags)})",
                    )

        dispatch_payload = extract_quickstart_dispatch_json(doc_text)
        self.assertEqual(dispatch_payload.get("role"), "writer")
        self.assertEqual(dispatch_payload.get("isolation"), "worktree")
        self.assertIsInstance(dispatch_payload.get("ownedFiles"), list)
        self.assertTrue(dispatch_payload.get("ownedFiles"))
        self.assertIn(dispatch_payload.get("maxCostTier"), ("paid_low", "paid_mid", "paid_high", "free_pool"))
        self.assertIsInstance(dispatch_payload.get("prompt"), str)

    def test_install_sh_isolated_syntax_help_valid_and_tamper_fail_closed(self) -> None:
        sh_bin = find_posix_sh()
        if not sh_bin:
            self.skipTest("No POSIX sh available")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env = make_isolated_env(tmp_path)
            script = write_lf_copy(INSTALL_SH, tmp_path / "install.sh")
            script_posix = to_posix_path(script, sh_bin, env=env)

            syn = subprocess.run([sh_bin, "-n", script_posix], env=env, capture_output=True, text=True)
            self.assertEqual(syn.returncode, 0, f"install.sh syntax check failed:\n{syn.stderr}")

            hlp = subprocess.run([sh_bin, script_posix, "--help"], env=env, capture_output=True, text=True)
            self.assertEqual(hlp.returncode, 0, f"install.sh --help failed:\n{hlp.stderr}")
            for flag in ("--local-archive", "--checksums", "--install-dir", "--no-path-update"):
                self.assertIn(flag, hlp.stdout)

            stage = "axon-v0.2.1-linux-x86_64"
            archive_name = f"{stage}.tar.gz"
            archive_path = tmp_path / archive_name
            digest = make_mock_axon_tar_gz(archive_path, stage)
            sums_path = tmp_path / "SHA256SUMS.txt"
            sums_path.write_text(f"{digest}  {archive_name}\n", encoding="utf-8", newline="\n")

            good_dir = tmp_path / "install-good"
            ok_proc = subprocess.run(
                [
                    sh_bin,
                    script_posix,
                    "--local-archive",
                    to_posix_path(archive_path, sh_bin, env=env),
                    "--checksums",
                    to_posix_path(sums_path, sh_bin, env=env),
                    "--install-dir",
                    to_posix_path(good_dir, sh_bin, env=env),
                    "--no-path-update",
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(ok_proc.returncode, 0, f"Valid install.sh failed:\n{ok_proc.stdout}\n{ok_proc.stderr}")
            self.assertTrue((good_dir / "axon").is_file())
            self.assertIn("SHA-256 verified OK", ok_proc.stdout)
            self.assertIn("axon doctor --json exited 0", ok_proc.stdout)
            for profile_name in (".profile", ".bashrc", ".zshrc"):
                self.assertFalse((Path(env["HOME"]) / profile_name).exists())

            bad_archive = tmp_path / "tampered" / archive_name
            make_tampered_copy(archive_path, bad_archive)
            bad_dir = tmp_path / "install-bad"
            bad_proc = subprocess.run(
                [
                    sh_bin,
                    script_posix,
                    "--local-archive",
                    to_posix_path(bad_archive, sh_bin, env=env),
                    "--checksums",
                    to_posix_path(sums_path, sh_bin, env=env),
                    "--install-dir",
                    to_posix_path(bad_dir, sh_bin, env=env),
                    "--no-path-update",
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(bad_proc.returncode, 0, "Tampered archive must fail closed")
            self.assertIn("SHA-256 verification FAILED", bad_proc.stderr)
            self.assertFalse((bad_dir / "axon").exists())

    @unittest.skipUnless(os.name == "nt", "Windows PowerShell installer test")
    def test_install_ps1_isolated_syntax_help_valid_and_tamper_fail_closed(self) -> None:
        pwsh = find_pwsh()
        if not pwsh:
            self.skipTest("No pwsh/powershell available")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            env = make_isolated_env(tmp_path)

            # 1) AST parse check + parameter help check.
            ast_cmd = (
                "$tokens = $null; $errors = $null; "
                f"[void][System.Management.Automation.Language.Parser]::ParseFile('{INSTALL_PS1}', [ref]$tokens, [ref]$errors); "
                "if ($errors -and $errors.Count -gt 0) { $errors | ForEach-Object { Write-Error $_.Message }; exit 1 }; "
                f"$h = Get-Help -Name '{INSTALL_PS1}'; "
                "$names = @($h.parameters.parameter | ForEach-Object { $_.name }); "
                "Write-Output ($names -join ',')"
            )
            ast_proc = subprocess.run(
                [pwsh, "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", ast_cmd],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(ast_proc.returncode, 0, f"install.ps1 AST/help check failed:\n{ast_proc.stderr}\n{ast_proc.stdout}")
            reported_params = {p.strip() for p in ast_proc.stdout.strip().splitlines()[-1].split(",") if p.strip()}
            for expected_param in ("Version", "Repo", "InstallDir", "LocalArchive", "ChecksumsFile", "AddToPath", "NoPathUpdate"):
                self.assertIn(expected_param, reported_params, f"Missing parameter -{expected_param} in install.ps1")

            # 2) Tampered 1-byte zip must fail closed before extraction.
            archive_name = "axon-v0.2.1-windows-x86_64.zip"
            dummy_zip = tmp_path / archive_name
            with zipfile.ZipFile(dummy_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.writestr("axon-v0.2.1-windows-x86_64/axon.exe", b"dummy-payload")
            dummy_digest = hashlib.sha256(dummy_zip.read_bytes()).hexdigest()
            dummy_sums = tmp_path / "SHA256SUMS.txt"
            dummy_sums.write_text(f"{dummy_digest}  {archive_name}\n", encoding="utf-8", newline="\n")

            bad_zip = tmp_path / "tampered" / archive_name
            make_tampered_copy(dummy_zip, bad_zip)
            bad_dir = tmp_path / "ps1-bad"
            bad_proc = subprocess.run(
                [
                    pwsh,
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(INSTALL_PS1),
                    "-LocalArchive",
                    str(bad_zip),
                    "-ChecksumsFile",
                    str(dummy_sums),
                    "-InstallDir",
                    str(bad_dir),
                    "-NoPathUpdate",
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(bad_proc.returncode, 0, "Tampered zip must be rejected by install.ps1")
            self.assertIn("SHA-256 verification FAILED", bad_proc.stderr + bad_proc.stdout)
            self.assertFalse((bad_dir / "axon.exe").exists())

            # 3) Valid offline zip install end-to-end using resolved real axon.exe (read-only copy).
            bin_path, _ = resolve_axon_binary()
            if not bin_path or bin_path.suffix.lower() != ".exe":
                self.skipTest("No prebuilt axon.exe available for valid install.ps1 self-check execution")

            valid_zip = tmp_path / "valid" / archive_name
            valid_zip.parent.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(valid_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.write(bin_path, arcname="axon-v0.2.1-windows-x86_64/axon.exe")
            valid_digest = hashlib.sha256(valid_zip.read_bytes()).hexdigest()
            valid_sums = valid_zip.parent / "SHA256SUMS.txt"
            valid_sums.write_text(f"{valid_digest}  {archive_name}\n", encoding="utf-8", newline="\n")

            good_dir = tmp_path / "ps1-good"
            ok_proc = subprocess.run(
                [
                    pwsh,
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(INSTALL_PS1),
                    "-LocalArchive",
                    str(valid_zip),
                    "-ChecksumsFile",
                    str(valid_sums),
                    "-InstallDir",
                    str(good_dir),
                    "-NoPathUpdate",
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(ok_proc.returncode, 0, f"Valid install.ps1 failed:\n{ok_proc.stdout}\n{ok_proc.stderr}")
            self.assertTrue((good_dir / "axon.exe").is_file())
            self.assertIn("SHA-256 verified OK", ok_proc.stdout)
            self.assertIn("AXON installation completed and verified.", ok_proc.stdout)

    def test_isolated_runtime_cli_onboarding_smoke(self) -> None:
        bin_path, source = resolve_axon_binary()
        if not bin_path:
            self.skipTest(f"No axon binary available ({source}); static contract checks still ran")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            dummy_ds = "dummy-deepseek-not-real-0001"
            dummy_oa = "dummy-openai-not-real-0002"
            env = make_isolated_env(
                tmp_path,
                extra={
                    "DEEPSEEK_API_KEY": dummy_ds,
                    "OPENAI_API_KEY": dummy_oa,
                },
            )

            # 1) axon version --json
            ver = subprocess.run([str(bin_path), "version", "--json"], env=env, capture_output=True, text=True)
            self.assertEqual(ver.returncode, 0, f"version --json failed: {ver.stderr}")
            ver_json = json.loads(ver.stdout)
            self.assertRegex(str(ver_json.get("binarySha256", "")), r"^[0-9a-f]{64}$")
            self.assertTrue(ver_json.get("version"))

            # 2) axon doctor --json
            doc = subprocess.run([str(bin_path), "doctor", "--json"], env=env, capture_output=True, text=True)
            self.assertEqual(doc.returncode, 0, f"doctor --json failed: {doc.stderr}")
            doc_json = json.loads(doc.stdout)
            self.assertTrue(doc_json.get("l0CommandGuard", {}).get("ok"))

            # 3) axon pool status --config <tmp/pool.toml> --db <tmp/pool.db> --json (never echo secrets)
            pool_toml = tmp_path / "pool.toml"
            pool_db = tmp_path / "pool.db"
            pool_toml.write_text(extract_quickstart_pool_toml(QUICKSTART_MD.read_text(encoding="utf-8")), encoding="utf-8")
            st = subprocess.run(
                [
                    str(bin_path),
                    "pool",
                    "status",
                    "--config",
                    str(pool_toml),
                    "--db",
                    str(pool_db),
                    "--json",
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(st.returncode, 0, f"pool status --json failed: {st.stderr}\n{st.stdout}")
            self.assertNotIn(dummy_ds, st.stdout + st.stderr, "pool status must never echo DEEPSEEK_API_KEY")
            self.assertNotIn(dummy_oa, st.stdout + st.stderr, "pool status must never echo OPENAI_API_KEY")
            st_json = json.loads(st.stdout)
            endpoints = st_json.get("endpoints", [])
            self.assertEqual(len(endpoints), 2, f"Expected 2 configured endpoints, got: {st.stdout}")

            # 4) axon mcp --workspace <tmp/demo-repo> --pool-port 4771 --allow-writer --config (pure print, no network)
            demo_repo = tmp_path / "demo-repo"
            demo_repo.mkdir()
            mcp = subprocess.run(
                [
                    str(bin_path),
                    "mcp",
                    "--workspace",
                    str(demo_repo),
                    "--pool-port",
                    "4771",
                    "--allow-writer",
                    "--config",
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertEqual(mcp.returncode, 0, f"mcp --config failed: {mcp.stderr}")
            mcp_json = json.loads(mcp.stdout)
            self.assertIn("mcpServers", mcp_json)
            self.assertIn("axon", mcp_json["mcpServers"])

    def test_cold_start_step_audit_and_friction_summary(self) -> None:
        summary = build_cold_start_summary()
        self.assertGreaterEqual(int(summary["mandatoryStepCount"]), 5)
        self.assertGreaterEqual(int(summary["cliCommandsChecked"]), 6)
        self.assertGreaterEqual(int(summary["frictionPointCount"]), 4)
        self.assertIn("runtimeBinary", summary)
        self.assertIsInstance(summary["runtimeBinary"]["available"], bool)


if __name__ == "__main__":
    if "--summary" in sys.argv:
        sys.argv.remove("--summary")
        print(json.dumps(build_cold_start_summary(), ensure_ascii=False, indent=2))
        raise SystemExit(0)
    unittest.main()
