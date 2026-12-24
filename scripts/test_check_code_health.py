#!/usr/bin/env python3
"""Unit tests for scripts/check_code_health.py (stdlib unittest only)."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import check_code_health as health  # noqa: E402


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8", newline="\n")


def _make_baseline_repo(root: Path) -> Path:
    """Create a minimal valid dual-workspace fixture repo with budget initialized."""
    _write(
        root / "Cargo.toml",
        '[workspace]\nmembers = ["crates/axon-core", "crates/axon-security"]\n',
    )
    _write(
        root / "crates" / "axon-core" / "Cargo.toml",
        '[package]\nname = "axon-core"\nversion = "0.1.0"\n\n[dependencies]\n',
    )
    _write(
        root / "crates" / "axon-core" / "src" / "lib.rs",
        "pub fn ok() -> u32 {\n    42\n}\n",
    )
    _write(
        root / "crates" / "axon-security" / "Cargo.toml",
        (
            '[package]\nname = "axon-security"\nversion = "0.1.0"\n\n'
            "[dependencies]\naxon-core.workspace = true\n"
        ),
    )
    _write(
        root / "crates" / "axon-security" / "src" / "lib.rs",
        "pub fn check() -> bool {\n    true\n}\n",
    )
    _write(
        root / "axon-client-foundation" / "Cargo.toml",
        '[workspace]\nmembers = ["axon-protocol", "axon-budget"]\n',
    )
    _write(
        root / "axon-client-foundation" / "axon-protocol" / "Cargo.toml",
        '[package]\nname = "axon-protocol"\nversion = "0.1.0"\n\n[dependencies]\n',
    )
    _write(
        root / "axon-client-foundation" / "axon-protocol" / "src" / "lib.rs",
        "pub const V: u8 = 1;\n",
    )
    _write(
        root / "axon-client-foundation" / "axon-budget" / "Cargo.toml",
        (
            '[package]\nname = "axon-budget"\nversion = "0.1.0"\n\n'
            "[dependencies]\naxon-protocol = { workspace = true }\n"
        ),
    )
    _write(
        root / "axon-client-foundation" / "axon-budget" / "src" / "lib.rs",
        "pub fn cap() -> u64 {\n    100\n}\n",
    )

    budget_path = root / "scripts" / "file_budget.json"
    rc = health.main(["--repo", str(root), "--budget", str(budget_path), "--init"])
    assert rc == 0, f"init failed with {rc}"
    return budget_path


class TestCheckCodeHealth(unittest.TestCase):
    def test_baseline_repo_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            rc = health.main(["--repo", str(root), "--budget", str(budget_path)])
            self.assertEqual(rc, 0)

    def test_new_file_1201_prod_lines_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            body = "\n".join(f"pub const C_{i}: usize = {i};" for i in range(1201)) + "\n"
            _write(root / "crates" / "axon-core" / "src" / "big.rs", body)
            result = health.evaluate_repo(root, health.load_budget(budget_path))
            self.assertFalse(result["ok"])
            self.assertTrue(
                any("prod_lines:" in v and "big.rs" in v for v in result["violations"])
            )

    def test_ratcheted_plus_one_fails_and_shrink_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = root / "crates" / "axon-core" / "src" / "legacy.rs"
            _write(
                target,
                "\n".join(f"pub const X_{i}: usize = {i};" for i in range(1300)) + "\n",
            )
            budget_path = _make_baseline_repo(root)
            budget = health.load_budget(budget_path)
            self.assertEqual(
                budget["prod_line_ceilings"]["crates/axon-core/src/legacy.rs"], 1300
            )

            # +1 line must fail
            _write(
                target,
                "\n".join(f"pub const X_{i}: usize = {i};" for i in range(1301)) + "\n",
            )
            res_grow = health.evaluate_repo(root, budget)
            self.assertFalse(res_grow["ok"])
            self.assertTrue(any("prod_lines:" in v for v in res_grow["violations"]))

            # Shrinking below ceiling must pass and emit ratchet warning
            _write(
                target,
                "\n".join(f"pub const X_{i}: usize = {i};" for i in range(1250)) + "\n",
            )
            res_shrink = health.evaluate_repo(root, budget)
            self.assertTrue(res_shrink["ok"])
            self.assertTrue(
                any("shrunk prod_line_ceilings" in w for w in res_shrink["ratchet_warnings"])
            )

    def test_cfg_test_external_mod_decl_not_misclassified(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            src = (
                "pub fn prod_a() -> u32 {\n    1\n}\n\n"
                "#[cfg(test)]\n"
                "mod tests;\n\n"
                "pub fn prod_b() -> u32 {\n    2\n}\n"
            )
            path = root / "crates" / "axon-core" / "src" / "ext_mod.rs"
            _write(path, src)
            m = health.analyze_rust_file(path, "crates/axon-core/src/ext_mod.rs", 120)
            self.assertEqual(m.inline_test_lines, 0)
            self.assertEqual(m.prod_lines, m.total_lines)
            self.assertTrue(
                health.evaluate_repo(root, health.load_budget(budget_path))["ok"]
            )

    def test_inline_test_301_lines_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            # #[cfg(test)] (1) + mod tests { (1) + 298 body lines + } (1) = 301 lines
            test_body = "\n".join(f"    const T_{i}: usize = {i};" for i in range(298))
            src = f"pub fn ok() -> u32 {{ 1 }}\n#[cfg(test)]\nmod tests {{\n{test_body}\n}}\n"
            path = root / "crates" / "axon-core" / "src" / "inline_big.rs"
            _write(path, src)
            m = health.analyze_rust_file(path, "crates/axon-core/src/inline_big.rs", 120)
            self.assertEqual(m.inline_test_lines, 301)
            self.assertEqual(m.prod_lines, 1)

            result = health.evaluate_repo(root, health.load_budget(budget_path))
            self.assertFalse(result["ok"])
            self.assertTrue(
                any("inline_test_lines:" in v for v in result["violations"])
            )

    def test_long_prod_fn_121_fails_and_lexer_avoids_false_positives(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)

            # Tricky short function with lifetimes, char literals, raw strings,
            # escaped strings, line comments, and nested block comments containing braces.
            tricky_short = (
                "pub trait DeclOnly {\n"
                "    fn decl_without_body<'a>(&'a self) -> &'a str;\n"
                "}\n\n"
                "pub fn tricky<'a, 'b>(x: &'a str, _y: &'b str) -> &'a str {\n"
                "    let _c1 = '{';\n"
                "    let _c2 = '}';\n"
                "    let _c3 = '\\'';\n"
                "    let _c4 = '\\\\';\n"
                '    let _s1 = "{{{ \\" }}}";\n'
                '    let _s2 = r#"{{{ " }}} "#;\n'
                '    let _s3 = br##"{{{"#"}}}##;\n'
                "    // {{{ unbalanced comment braces\n"
                "    /* outer {{{ /* nested {{{ */ }}} */\n"
                "    x\n"
                "}\n"
            )
            tricky_path = root / "crates" / "axon-core" / "src" / "tricky.rs"
            _write(tricky_path, tricky_short)
            m_tricky = health.analyze_rust_file(
                tricky_path, "crates/axon-core/src/tricky.rs", 120
            )
            self.assertEqual(len(m_tricky.long_fns), 0)
            self.assertTrue(
                health.evaluate_repo(root, health.load_budget(budget_path))["ok"]
            )

            # Now add a 121-line production function: header (1) + 119 body + closing brace (1) = 121
            body = "\n".join(f"    let _v{i} = {i};" for i in range(119))
            long_src = f"pub fn too_long() {{\n{body}\n}}\n"
            long_path = root / "crates" / "axon-core" / "src" / "long_fn.rs"
            _write(long_path, long_src)
            m_long = health.analyze_rust_file(
                long_path, "crates/axon-core/src/long_fn.rs", 120
            )
            self.assertEqual(len(m_long.long_fns), 1)
            self.assertEqual(m_long.long_fns[0].name, "too_long")
            self.assertEqual(m_long.long_fns[0].lines, 121)

            result = health.evaluate_repo(root, health.load_budget(budget_path))
            self.assertFalse(result["ok"])
            self.assertTrue(
                any("long_fn:" in v and "too_long(121L" in v for v in result["violations"])
            )

    def test_forbidden_filenames_fail(self) -> None:
        for bad_name in ("utils.rs", "part1.rs"):
            with self.subTest(bad_name=bad_name):
                with tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    budget_path = _make_baseline_repo(root)
                    _write(
                        root / "crates" / "axon-core" / "src" / bad_name,
                        "pub fn f() {}\n",
                    )
                    result = health.evaluate_repo(root, health.load_budget(budget_path))
                    self.assertFalse(result["ok"])
                    self.assertTrue(
                        any(
                            "forbidden_filename:" in v and bad_name in v
                            for v in result["violations"]
                        )
                    )

    def test_crate_dag_violations(self) -> None:
        # 1. Disallowed dependency
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            _write(
                root / "crates" / "axon-core" / "Cargo.toml",
                (
                    '[package]\nname = "axon-core"\nversion = "0.1.0"\n\n'
                    "[dependencies]\naxon-security = { path = \"../axon-security\" }\n"
                ),
            )
            result = health.evaluate_repo(root, health.load_budget(budget_path))
            self.assertFalse(result["ok"])
            self.assertTrue(
                any("disallowed dependency" in v for v in result["violations"])
            )
            # Also creates a cycle axon-core -> axon-security -> axon-core
            self.assertTrue(
                any("dependency cycle detected" in v for v in result["violations"])
            )

        # 2. Undeclared crate
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            _write(
                root / "crates" / "axon-mystery" / "Cargo.toml",
                '[package]\nname = "axon-mystery"\nversion = "0.1.0"\n\n[dependencies]\n',
            )
            _write(
                root / "crates" / "axon-mystery" / "src" / "lib.rs",
                "pub fn m() {}\n",
            )
            result = health.evaluate_repo(root, health.load_budget(budget_path))
            self.assertFalse(result["ok"])
            self.assertTrue(
                any("undeclared crate 'axon-mystery'" in v for v in result["violations"])
            )

        # 3. Cross-workspace dependency (axon-client-foundation/* -> crates/*)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            _write(
                root / "axon-client-foundation" / "axon-budget" / "Cargo.toml",
                (
                    '[package]\nname = "axon-budget"\nversion = "0.1.0"\n\n'
                    "[dependencies]\naxon-protocol.workspace = true\n"
                    'axon-core = { path = "../../crates/axon-core" }\n'
                ),
            )
            result = health.evaluate_repo(root, health.load_budget(budget_path))
            self.assertFalse(result["ok"])
            self.assertTrue(
                any("cross-workspace dependency forbidden" in v for v in result["violations"])
            )

    def test_cargo_toml_trailing_blank_line_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            _write(
                root / "axon-client-foundation" / "axon-budget" / "Cargo.toml",
                (
                    '[package]\nname = "axon-budget"\nversion = "0.1.0"\n\n'
                    "[dependencies]\naxon-protocol = { workspace = true }\n\n"
                ),
            )
            result = health.evaluate_repo(root, health.load_budget(budget_path))
            self.assertFalse(result["ok"])
            self.assertTrue(
                any(
                    "Cargo.toml EOF hygiene:" in v and "axon-budget/Cargo.toml" in v
                    for v in result["violations"]
                )
            )

    def test_tighten_lowers_and_drops_without_raising(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            f_shrink = root / "crates" / "axon-core" / "src" / "shrink_me.rs"
            f_drop = root / "crates" / "axon-core" / "src" / "drop_me.rs"
            f_grow = root / "crates" / "axon-core" / "src" / "grow_me.rs"

            _write(f_shrink, "\n".join(f"const A_{i}: usize = {i};" for i in range(1350)) + "\n")
            _write(f_drop, "\n".join(f"const B_{i}: usize = {i};" for i in range(1250)) + "\n")
            _write(f_grow, "\n".join(f"const C_{i}: usize = {i};" for i in range(1300)) + "\n")

            budget_path = _make_baseline_repo(root)

            # Shrink f_shrink to 1220 (still > 1200 -> lower ceiling)
            _write(f_shrink, "\n".join(f"const A_{i}: usize = {i};" for i in range(1220)) + "\n")
            # Drop f_drop to 500 (<= 1200 -> drop ceiling)
            _write(f_drop, "\n".join(f"const B_{i}: usize = {i};" for i in range(500)) + "\n")
            # Grow f_grow to 1400 -> must NOT raise ceiling above 1300
            _write(f_grow, "\n".join(f"const C_{i}: usize = {i};" for i in range(1400)) + "\n")

            rc = health.main(["--repo", str(root), "--budget", str(budget_path), "--tighten"])
            self.assertEqual(rc, 0)

            updated = health.load_budget(budget_path)
            ceilings = updated["prod_line_ceilings"]
            self.assertEqual(ceilings["crates/axon-core/src/shrink_me.rs"], 1220)
            self.assertNotIn("crates/axon-core/src/drop_me.rs", ceilings)
            self.assertEqual(ceilings["crates/axon-core/src/grow_me.rs"], 1300)

    def test_regex_fallback_parses_dependencies(self) -> None:
        sample = (
            '[package]\nname = "demo"\n\n'
            "[dependencies]\n"
            "axon-core.workspace = true\n"
            'axon-store = { path = "../axon-store" }\n'
            'renamed = { package = "axon-security", workspace = true }\n\n'
            "[build-dependencies]\n"
            'axon-router = { workspace = true }\n\n'
            "[dev-dependencies]\n"
            "axon-cli.workspace = true\n"
        )
        deps = {
            d
            for d in health._parse_cargo_deps_fallback(sample)
            if d.startswith("axon-")
        }
        self.assertEqual(
            deps, {"axon-core", "axon-store", "axon-security", "axon-router"}
        )

    def test_sync_map_generates_valid_manifest_and_repo_map(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)

            rc_sync = health.main(
                ["--repo", str(root), "--budget", str(budget_path), "--sync-map"]
            )
            self.assertEqual(rc_sync, 0)

            manifest_path = root / health.MANIFEST_REL_PATH
            repo_map_path = root / health.REPO_MAP_REL_PATH
            self.assertTrue(manifest_path.is_file())
            self.assertTrue(repo_map_path.is_file())

            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertEqual(manifest["schema_version"], 1)
            self.assertIsInstance(manifest["crates"], list)
            self.assertIsInstance(manifest["modules"], list)
            self.assertGreater(len(manifest["crates"]), 0)
            self.assertGreater(len(manifest["modules"]), 0)

            required_module_keys = {
                "path",
                "crate",
                "role",
                "summary",
                "prod_lines",
                "budget_ceiling",
                "budget_headroom",
                "fast_verify_cmd",
                "protected_tests",
                "deps",
                "invariants",
            }
            for mod in manifest["modules"]:
                self.assertTrue(required_module_keys.issubset(mod.keys()))
                self.assertIsInstance(mod["invariants"], list)
                self.assertEqual(mod["invariants"], sorted(mod["invariants"]))

            repo_map_text = repo_map_path.read_text(encoding="utf-8")
            repo_map_lines = repo_map_text.splitlines()
            self.assertGreater(len(repo_map_lines), 0)
            self.assertEqual(
                repo_map_lines[0],
                "<!-- GENERATED BY scripts/check_code_health.py — DO NOT EDIT BY HAND -->",
            )
            self.assertLessEqual(len(repo_map_lines), 250)
            self.assertLessEqual(len(repo_map_text.encode("utf-8")), 8192)

            rc_check = health.main(["--repo", str(root), "--budget", str(budget_path)])
            self.assertEqual(rc_check, 0)

    def test_invariant_detection_and_referee_protected_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)

            # Add axon-pool crate so its modules are discovered and pass DAG rules.
            _write(
                root / "crates" / "axon-pool" / "Cargo.toml",
                (
                    '[package]\nname = "axon-pool"\nversion = "0.1.0"\n\n'
                    "[dependencies]\naxon-core.workspace = true\n"
                ),
            )
            _write(
                root / "crates" / "axon-pool" / "src" / "lib.rs",
                "pub mod fast_path;\npub mod file_budget;\npub mod test_guard;\n",
            )
            _write(
                root / "crates" / "axon-pool" / "src" / "fast_path.rs",
                "//! Fast path execution.\npub fn run() -> bool { true }\n",
            )
            _write(
                root / "crates" / "axon-pool" / "src" / "test_guard.rs",
                "//! Test guard.\npub fn guard() -> bool { true }\n",
            )
            _write(
                root / "crates" / "axon-pool" / "src" / "file_budget.rs",
                "//! File budget.\npub fn budget_ok() -> bool { true }\n",
            )

            # Add axon-core fixtures + Lean model + protocol model check test.
            _write(
                root / "crates" / "axon-core" / "src" / "kani_proofs.rs",
                "//! Kani proofs.\n#[kani::proof]\nfn proof_trivial() {}\n",
            )
            _write(
                root / "crates" / "axon-core" / "src" / "budget.rs",
                "//! Budget accounting.\npub fn remaining(limit: u64, used: u64) -> u64 { limit.saturating_sub(used) }\n",
            )
            _write(
                root / "verification" / "BudgetModel.lean",
                "theorem budget_nonneg : True := trivial\n",
            )
            _write(
                root / "crates" / "axon-store" / "tests" / "protocol_model_check.rs",
                "#[test]\nfn protocol_ok() {}\n",
            )

            manifest = health.build_module_manifest(root, health.load_budget(budget_path))
            mods_by_path = {m["path"]: m for m in manifest["modules"]}

            for m in manifest["modules"]:
                self.assertEqual(m["invariants"], sorted(m["invariants"]))

            kani_invs = set(mods_by_path["crates/axon-core/src/kani_proofs.rs"]["invariants"])
            self.assertTrue({"kani", "referee_protected"}.issubset(kani_invs))

            budget_invs = set(mods_by_path["crates/axon-core/src/budget.rs"]["invariants"])
            self.assertTrue(
                {"kani", "lean4", "protocol_model_check"}.issubset(budget_invs)
            )

            fast_path_invs = set(mods_by_path["crates/axon-pool/src/fast_path.rs"]["invariants"])
            self.assertIn("public_api_guard", fast_path_invs)

            test_guard_invs = set(mods_by_path["crates/axon-pool/src/test_guard.rs"]["invariants"])
            self.assertTrue({"test_guard", "referee_protected"}.issubset(test_guard_invs))

            file_budget_invs = set(mods_by_path["crates/axon-pool/src/file_budget.rs"]["invariants"])
            self.assertIn("referee_protected", file_budget_invs)

        # Verify is_referee_protected_path matching rules.
        protected_cases = [
            "crates/axon-pool/src/file_budget.rs",
            r"crates\axon-core\src\kani_proofs.rs",
            "./scripts/check_code_health.py",
            "./Scripts/Self-Repair/Trial.MJS",
            "CRATES/AXON-POOL/SRC/TEST_GUARD.RS",
            "verification/BudgetModel.lean",
            r".\verification\StateMachine.LEAN",
            "scripts/self-repair/hidden/case_01.rs",
            "tests/hidden/eval_suite.rs",
            ".local/hidden-tests/secret.rs",
            "crates/axon-core/src/hidden_tests/mod.rs",
            "crates/axon-core/tests/budget_hidden_test.rs",
            "scripts/run_hidden_eval.py",
        ]
        for path in protected_cases:
            with self.subTest(protected=path):
                self.assertTrue(health.is_referee_protected_path(path))

        ordinary_cases = [
            "crates/axon-core/src/lib.rs",
            "crates/axon-core/src/budget.rs",
            "crates/axon-pool/src/fast_path.rs",
            "docs/REPO_MAP.md",
            "verification/README.md",
        ]
        for path in ordinary_cases:
            with self.subTest(ordinary=path):
                self.assertFalse(health.is_referee_protected_path(path))

    def test_sync_map_drift_and_staleness_enforcement(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            budget_path = _make_baseline_repo(root)
            manifest_path = root / health.MANIFEST_REL_PATH
            repo_map_path = root / health.REPO_MAP_REL_PATH

            def sync_map() -> int:
                return health.main(
                    ["--repo", str(root), "--budget", str(budget_path), "--sync-map"]
                )

            def check_cli() -> int:
                return health.main(
                    ["--repo", str(root), "--budget", str(budget_path), "--check"]
                )

            def assert_map_stale(label: str) -> None:
                with self.subTest(case=label):
                    self.assertNotEqual(check_cli(), 0)
                    result = health.evaluate_repo(root, health.load_budget(budget_path))
                    self.assertFalse(result["ok"])
                    self.assertTrue(
                        any(v.startswith("map_stale:") for v in result["violations"]),
                        f"expected map_stale: violation for {label}, got {result['violations']}",
                    )

            self.assertEqual(sync_map(), 0)
            self.assertEqual(check_cli(), 0)

            # 1. Modifying a .rs file causes --check to fail with map_stale:.
            _write(
                root / "crates" / "axon-core" / "src" / "lib.rs",
                "//! Updated doc.\npub fn ok() -> u32 {\n    42\n}\npub fn extra() -> u32 {\n    7\n}\n",
            )
            assert_map_stale("modified_rs_file")

            # Re-sync restores clean check.
            self.assertEqual(sync_map(), 0)
            self.assertEqual(check_cli(), 0)

            # 2. Manually editing scripts/module_manifest.json causes map_stale:.
            manifest_path.write_text(
                manifest_path.read_text(encoding="utf-8") + "\n",
                encoding="utf-8",
                newline="\n",
            )
            assert_map_stale("edited_manifest")
            self.assertEqual(sync_map(), 0)
            self.assertEqual(check_cli(), 0)

            # 3. Manually editing docs/REPO_MAP.md causes map_stale:.
            repo_map_path.write_text(
                repo_map_path.read_text(encoding="utf-8") + "<!-- manual edit -->\n",
                encoding="utf-8",
                newline="\n",
            )
            assert_map_stale("edited_repo_map")
            self.assertEqual(sync_map(), 0)
            self.assertEqual(check_cli(), 0)

            # 4. Deleting scripts/module_manifest.json causes map_stale:.
            manifest_path.unlink()
            assert_map_stale("deleted_manifest")
            self.assertEqual(sync_map(), 0)
            self.assertEqual(check_cli(), 0)

            # 5. Deleting docs/REPO_MAP.md causes map_stale:.
            repo_map_path.unlink()
            assert_map_stale("deleted_repo_map")

            # 6. Re-running --sync-map restores --check to return 0.
            self.assertEqual(sync_map(), 0)
            self.assertEqual(check_cli(), 0)


if __name__ == "__main__":
    unittest.main()
