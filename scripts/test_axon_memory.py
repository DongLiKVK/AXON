"""Local end-to-end tests. All Git, dashboard and ledger files are temporary."""
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


class MemoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name) / "Axon 测试"
        self.desk = Path(tmp.name) / "board"
        self.desk.mkdir()
        self.script = self.repo / "scripts" / "axon_memory.py"
        self.script.parent.mkdir(parents=True)
        shutil.copyfile(Path(__file__).with_name("axon_memory.py"), self.script)
        self.legacy = self.desk / "Axon-Iteration.py"
        shutil.copyfile(self.script, self.legacy)
        self.page = self.desk / "Axon-Rust.html"
        self.page.write_bytes(b'<script type="application/json" id="axonIterations">[]</script>')
        self.log = self.desk / "Axon-Iterations" / "events.jsonl"
        self.env = {k:v for k,v in os.environ.items() if not k.startswith("GIT_")}
        self.env.update(AXON_MEMORY_DIR=str(self.desk), GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        self.git("init", "-q")
        self.git("config", "user.name", "test")
        self.git("config", "user.email", "test@example.invalid")
        (self.repo / ".gitignore").write_text(".local/" + chr(10) + ".env*", encoding="utf8")
        self.code = self.repo / "sample.rs"
        self.code.write_text("baseline", encoding="utf8")
        self.git("add", ".")
        self.git("commit", "-qm", "initial")
        self.code.write_text("pre-existing dirty file", encoding="utf8")
        self.cli("list")
        self.assertEqual(self.history(), [])

    def git(self, *args):
        return subprocess.check_output(
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", *args],
            cwd=self.repo, env=self.env
        ).decode().strip()

    def cli(self, *args, legacy=False, fail=False):
        exe = self.legacy if legacy else self.script
        try:
            r = subprocess.run([sys.executable, "-I", "-B", "-X", "utf8", str(exe), *args], cwd=self.desk,
                               env=self.env, capture_output=True, text=True, encoding="utf8", timeout=120)
        except subprocess.TimeoutExpired as exc:
            def decode(output):
                return output.decode("utf8", errors="replace") if isinstance(output, bytes) else output or ""

            self.fail(f"{exc.cmd} timed out after {exc.timeout}s\n"
                      f"stdout: {decode(exc.stdout)}\nstderr: {decode(exc.stderr)}")
        self.assertEqual(r.returncode == 0, not fail, r.stderr + r.stdout)
        return r.stdout

    def history(self):
        return [json.loads(line) for line in self.log.read_text(encoding="utf8").splitlines()] if self.log.exists() else []

    def test_workspace_skips_and_scopes_ls_files(self):
        spec = importlib.util.spec_from_file_location("axon_memory_test_mod", self.script)
        mod = importlib.util.module_from_spec(spec)
        old_flag = sys.dont_write_bytecode
        try:
            sys.dont_write_bytecode = True
            spec.loader.exec_module(mod)
        finally:
            sys.dont_write_bytecode = old_flag

        self.git("add", "sample.rs")
        self.git("commit", "-qm", "clean")
        calls = []
        original_git = mod.git

        def recording_git(repo, *args, optional=False):
            calls.append(args)
            return original_git(repo, *args, optional=optional)

        mod.git = recording_git
        try:
            snap_clean = mod.workspace(self.repo.resolve())
            self.assertEqual(snap_clean["files"], {})
            self.assertFalse(any("ls-files" in call for call in calls))

            self.code.write_text("dirty edit", encoding="utf8")
            (self.repo / "README.md").write_text("untracked", encoding="utf8")
            calls.clear()
            snap_dirty = mod.workspace(self.repo.resolve())
            self.assertEqual(set(snap_dirty["files"]), {"sample.rs", "README.md"})
            ls_calls = [call for call in calls if "ls-files" in call]
            self.assertEqual(len(ls_calls), 1)
            ls_call = ls_calls[0]
            self.assertIn("--literal-pathspecs", ls_call)
            self.assertIn("--", ls_call)
            sep = ls_call.index("--")
            self.assertEqual(set(ls_call[sep + 1:]), {"sample.rs", "README.md"})
        finally:
            mod.git = original_git

    def test_pending_and_claims(self):
        self.code.write_text("first", encoding="utf8")
        (self.repo / "README.md").write_text("second", encoding="utf8")
        (self.repo / ".env.local").write_text("ignored", encoding="utf8")
        (self.repo / "credentials.json").write_text("omitted", encoding="utf8")
        self.cli("scan")
        self.cli("scan")
        self.assertEqual({e["ref"] for e in self.history()}, {"sample.rs", "README.md"})
        self.assertEqual(len(self.history()), 2)
        other = next(e for e in self.history() if e["ref"] == "README.md")
        self.assertEqual(other["actor"], "未知")
        self.code.write_text("another save", encoding="utf8")
        self.cli("scan")
        self.assertEqual(len(self.history()), 2)
        self.cli("start", "task", "--actor", "Neon")
        uid = self.history()[-1]["id"]
        self.cli("log", uid, "--actor", "Neon", "--status", "待验证", "--change", "test", "--check", "unverified",
                 "--next", "verify", "--file", "sample.rs")
        self.assertEqual(self.history()[-2]["status"], "已关联")
        self.assertEqual(self.history()[-2]["ref"], uid)
        pending = self.cli("pending")
        self.assertIn(other["id"], pending)
        self.assertEqual(self.history()[-1]["actor"], "Neon")
        self.assertNotIn("omitted", self.log.read_text(encoding="utf8"))
        self.cli("verify")

    def test_direct_log_and_legacy_event(self):
        self.cli("start", "legacy", legacy=True)
        previous = self.history()[0]
        del previous["actor"]
        self.log.write_text(json.dumps(previous) + chr(10), encoding="utf8")
        self.page.write_bytes(b'<script type="application/json" id="axonIterations">[]</script>')
        self.cli("sync")
        self.code.write_text("changed", encoding="utf8")
        self.cli("scan")
        pending = self.history()[-1]
        self.code.write_text("changed again", encoding="utf8")
        self.cli("log", pending["id"], "--actor", "Neon", "--status", "已完成", "--change", "reviewed",
                 "--check", "ok", "--next", "done")
        self.cli("verify")
        self.assertEqual(len(self.history()), 3)
        self.assertEqual(self.history()[0], previous)
        self.assertEqual(self.history()[-1]["status"], "已完成")
        self.code.write_text("new effort", encoding="utf8")
        self.cli("scan")
        self.assertEqual(len(self.history()), 4)
        self.assertNotEqual(self.history()[-1]["id"], pending["id"])

    def test_reject_inconsistent_history(self):
        self.cli("start", "intact")
        before = self.page.read_bytes()
        event = self.history()[0]
        event["change"] = "diverged"
        self.log.write_text(json.dumps(event), encoding="utf8")
        self.cli("scan", fail=True)
        self.assertEqual(self.page.read_bytes(), before)
        self.assertEqual(self.history()[0]["change"], "diverged")

    def test_staging_and_commit(self):
        self.git("add", "sample.rs")
        self.cli("scan")
        self.assertEqual(self.history()[-1]["status"], "待补录")
        self.git("commit", "-qm", "must not store this message")
        sha = self.git("rev-parse", "HEAD")
        self.git("commit", "--allow-empty", "-qm", "another")
        self.cli("scan")
        self.cli("scan")
        self.assertEqual(len([e for e in self.history() if e.get("key", "").startswith("git:")]), 2)
        self.assertNotIn("must not store", self.log.read_text(encoding="utf8"))
        self.cli("add", "follow-up", "--actor", "DSH", "--commit", sha[:10], "--status", "已完成",
                 "--check", "ok", "--change", "reviewed", "--next", "done")
        self.assertIn(sha, self.history()[-1]["ref"])
        self.assertEqual(self.history()[-2]["key"], "git:" + sha)
        self.cli("verify")

    def test_bootstraps_and_skips(self):
        run = self.repo / ".local" / "runs" / "demo"
        run.mkdir(parents=True)
        for name in ("boot-1.log", "bootstrap.log"):
            (run / name).write_text('AXON bootstrap "run_0123456789" rejected 1 failing test(s), passed 11 after merge, replayed 16 events\nraw text', encoding="utf8")
        self.cli("pending")
        self.cli("scan")
        self.assertEqual(len(self.history()), 1)
        self.assertEqual(self.history()[0]["status"], "待验证")
        self.assertEqual(self.history()[0]["actor"], "Axon 自举")
        self.assertNotIn("raw text", self.log.read_text(encoding="utf8"))
        self.cli("add", "review", "--actor", "test", "--status", "已完成", "--change", "checked",
                 "--check", "ok", "--next", "none", "--run", "run_0123456789")
        self.assertEqual(self.history()[-2]["status"], "已关联")

    def test_concurrent_and_legacy(self):
        self.code.write_text("new change", encoding="utf8")
        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(lambda n: self.cli("start", "demo " + str(n), "--actor", "</script><img>", legacy=n % 2 == 0), range(6)))
        self.assertEqual(len(self.history()), 7)
        self.assertEqual(len(set(x["id"] for x in self.history())), 7)
        self.assertNotIn(b"<img>", self.page.read_bytes())
        self.cli("verify")
        self.log.unlink()
        self.cli("sync")
        self.assertEqual(len(self.history()), 7)
        self.cli("verify", legacy=True)
        before = self.history()
        self.cli("start", "invalid", "--actor", "abc" * 100, fail=True)
        self.assertEqual(before, self.history())


if __name__ == "__main__":
    unittest.main(verbosity=2)
