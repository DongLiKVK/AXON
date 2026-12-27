"""Regression tests for scripts/bootstrap_trace.py."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "bootstrap_trace.py"
AXON_MEMORY_PATH = REPO_ROOT / "scripts" / "axon_memory.py"


def _load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


bootstrap_trace = _load_module("bootstrap_trace_under_test", SCRIPT_PATH)


def _sample_event(uid="20260401-100000-abcd1234", title="基线任务"):
    return {
        "id": uid,
        "time": "2026-04-01T10:00:00+08:00",
        "title": title,
        "area": "Axon",
        "status": "已完成",
        "change": "完成基线初始化",
        "check": "单测全部通过",
        "next": "进入下一阶段",
        "ref": "commit:abc1234",
        "actor": "Neon",
    }


def _sample_record(**overrides):
    rec = {
        "id": "boot-001",
        "date": "2026-04-01",
        "base": "abc1234",
        "commit": "def5678",
        "title": "首轮自举验证",
        "tests": "before: 10 passed / 2 failed; after: 12 passed / 0 failed",
        "evidence": "scripts/tests/test_bootstrap_trace.py",
        "runtime": "Python 3.12 · Windows",
        "scoreBefore": 7.5,
        "scoreAfter": 8.25,
        "scoreNote": "新增回归测试并修复边界问题",
    }
    rec.update(overrides)
    return rec


class BootstrapTraceTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name).resolve()
        self.page = self.root / "Axon-Rust.html"
        self.archive = self.root / "Axon-Iterations"
        self.log = self.archive / "events.jsonl"
        self._orig_env = os.environ.get("AXON_MEMORY_DIR")
        os.environ["AXON_MEMORY_DIR"] = str(self.root)

    def tearDown(self):
        if self._orig_env is None:
            os.environ.pop("AXON_MEMORY_DIR", None)
        else:
            os.environ["AXON_MEMORY_DIR"] = self._orig_env
        self._tmp.cleanup()

    def _write_board(self, events=None, extra_prefix=b"", extra_suffix=b"", body=None):
        events = [] if events is None else events
        payload = json.dumps(events, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if body is None:
            html_bytes = (
                b"<!DOCTYPE html>\r\n"
                b'<html lang="zh-CN"><head><meta charset="utf-8"><title>Synthetic</title></head>\r\n'
                b"<body>\r\n"
                + extra_prefix
                + b'<main class="container">\r\n'
                b'  <section id="existing">Existing Board</section>\r\n'
                b'  <script type="application/json" id="otherAppConfig">{"keep":true,"n":42}</script>\r\n'
                b'  <script type="application/json" id="axonIterations">'
                + payload
                + b"</script>\r\n"
                b"</main>\r\n"
                + extra_suffix
                + b"</body></html>\r\n"
            )
        else:
            html_bytes = body
        self.page.write_bytes(html_bytes)
        self.archive.mkdir(exist_ok=True)
        if events:
            lines = b"".join(
                json.dumps(e, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
                for e in events
            )
            self.log.write_bytes(lines)
        elif self.log.exists():
            self.log.unlink()
        return html_bytes

    def test_schema_validation(self):
        # Valid changed scores allow empty scoreNote
        valid = bootstrap_trace.validate_record(
            _sample_record(scoreBefore=0, scoreAfter=10, scoreNote="")
        )
        self.assertEqual(valid["scoreBefore"], 0)
        self.assertEqual(valid["scoreAfter"], 10)
        self.assertEqual(valid["scoreNote"], "")

        bad_cases = [
            "not-a-dict",
            [],
            {**_sample_record(), "unexpected": "x"},
            {k: v for k, v in _sample_record().items() if k != "id"},
            {k: v for k, v in _sample_record().items() if k != "tests"},
            {k: v for k, v in _sample_record().items() if k != "scoreNote"},
            _sample_record(id="   "),
            _sample_record(id="bad\nid"),
            _sample_record(title=""),
            _sample_record(runtime=123),
            _sample_record(scoreBefore=True),
            _sample_record(scoreAfter=False),
            _sample_record(scoreBefore="7.5"),
            _sample_record(scoreBefore=-0.01),
            _sample_record(scoreAfter=10.01),
            _sample_record(scoreBefore=float("nan")),
            _sample_record(scoreAfter=float("inf")),
            _sample_record(scoreNote=123),
            # Unchanged or null scores require nonempty scoreNote
            _sample_record(scoreBefore=8, scoreAfter=8, scoreNote="   "),
            _sample_record(scoreBefore=None, scoreAfter=8, scoreNote=""),
            _sample_record(scoreBefore=8, scoreAfter=None, scoreNote=""),
            _sample_record(scoreBefore=None, scoreAfter=None, scoreNote=" "),
        ]
        for case in bad_cases:
            with self.subTest(case=case):
                with self.assertRaises(ValueError):
                    bootstrap_trace.validate_record(case)

    def test_score_and_null_handling(self):
        self.assertEqual(
            bootstrap_trace.format_score_summary(_sample_record(scoreBefore=7.5, scoreAfter=8.25)),
            "7.5 → 8.25（变化 +0.75）",
        )
        self.assertEqual(
            bootstrap_trace.format_score_summary(_sample_record(scoreBefore=8, scoreAfter=7.5)),
            "8 → 7.5（变化 -0.5）",
        )
        self.assertEqual(
            bootstrap_trace.format_score_summary(
                _sample_record(scoreBefore=8, scoreAfter=8, scoreNote="本次仅补测试，未调整评分")
            ),
            "8 → 8（变化 0）",
        )
        one_null = bootstrap_trace.format_score_summary(
            _sample_record(scoreBefore=8, scoreAfter=None, scoreNote="尚未复评")
        )
        self.assertEqual(one_null, "8 → 未评")
        self.assertNotIn("变化", one_null)

        both_null = bootstrap_trace.format_score_summary(
            _sample_record(scoreBefore=None, scoreAfter=None, scoreNote="本轮未评分")
        )
        self.assertEqual(both_null, "未评 → 未评")
        self.assertNotIn("变化", both_null)

        # Verify scores are never auto-raised when written to the board
        self._write_board([_sample_event()])
        rec = _sample_record(scoreBefore=7.0, scoreAfter=7.0, scoreNote="保持原评分")
        bootstrap_trace.apply_trace_record(rec)
        am = bootstrap_trace.load_axon_memory()
        _, stored, _, _ = bootstrap_trace.inspect_page(self.page.read_bytes(), am)
        self.assertEqual(stored, [rec])

    def test_insert_update_and_summary_visibility(self):
        self._write_board([_sample_event()])
        rec1 = _sample_record(id="boot-001", date="2026-04-01", title="第一轮")
        rec2 = _sample_record(
            id="boot-002",
            date="2026-04-02",
            title="第二轮",
            scoreBefore=None,
            scoreAfter=None,
            scoreNote="仅回归测试，未重评",
        )

        res1 = bootstrap_trace.apply_trace_record(rec1)
        self.assertEqual(res1["status"], "updated")
        self.assertEqual(res1["count"], 1)

        res2 = bootstrap_trace.apply_trace_record(rec2)
        self.assertEqual(res2["status"], "updated")
        self.assertEqual(res2["count"], 2)

        text = self.page.read_text(encoding="utf-8")
        # Immediately after <main class="container">
        main_pos = text.index('<main class="container">')
        start_pos = text.index("<!-- AXON_BOOTSTRAP_TRACE_START -->")
        self.assertEqual(text[main_pos + len('<main class="container">') : start_pos].strip(), "")
        self.assertIn("自举迭代 · 评分与测试", text)
        # Summary reflects latest entry and count; earlier entry remains accessible
        summary_block = text.split("<summary>", 1)[1].split("</summary>", 1)[0]
        self.assertIn("第二轮", summary_block)
        self.assertIn("未评 → 未评", summary_block)
        self.assertIn("共 2 条", summary_block)
        self.assertIn('data-trace-id="boot-001"', text)
        self.assertIn('data-trace-id="boot-002"', text)

    def test_idempotent_rerun_is_noop(self):
        self._write_board([_sample_event()])
        rec = _sample_record()
        res1 = bootstrap_trace.apply_trace_record(rec)
        self.assertEqual(res1["status"], "updated")
        after_first = self.page.read_bytes()
        mtime_first = self.page.stat().st_mtime_ns
        backups_before = sorted((self.archive / "backups").iterdir())

        res2 = bootstrap_trace.apply_trace_record(rec)
        self.assertEqual(res2["status"], "noop")
        self.assertIsNone(res2["backup"])
        self.assertEqual(self.page.read_bytes(), after_first)
        self.assertEqual(self.page.stat().st_mtime_ns, mtime_first)
        self.assertEqual(sorted((self.archive / "backups").iterdir()), backups_before)

    def test_conflicting_id_fails(self):
        self._write_board([_sample_event()])
        rec1 = _sample_record(id="boot-001", title="原始标题")
        bootstrap_trace.apply_trace_record(rec1)
        before = self.page.read_bytes()
        backups_before = sorted((self.archive / "backups").iterdir())

        conflict = _sample_record(id="boot-001", title="冲突标题")
        with self.assertRaisesRegex(ValueError, "冲突"):
            bootstrap_trace.apply_trace_record(conflict)
        self.assertEqual(self.page.read_bytes(), before)
        self.assertEqual(sorted((self.archive / "backups").iterdir()), backups_before)

    def test_missing_duplicate_and_malformed_tags(self):
        rec = _sample_record()
        ev_json = json.dumps([], separators=(",", ":")).encode("utf-8")
        ev_tag = b'<script type="application/json" id="axonIterations">' + ev_json + b"</script>"

        malformed_pages = [
            ("missing main", b"<html><body>" + ev_tag + b"</body></html>"),
            (
                "duplicate main",
                b'<html><body><main class="container"><main class="container">' + ev_tag + b"</main></body></html>",
            ),
            ("missing axonIterations", b'<html><body><main class="container"></main></body></html>'),
            (
                "duplicate axonIterations",
                b'<html><body><main class="container">' + ev_tag + ev_tag + b"</main></body></html>",
            ),
            (
                "unclosed axonIterations",
                b'<html><body><main class="container"><script type="application/json" id="axonIterations">[]</main></body></html>',
            ),
            (
                "start marker without end",
                b'<html><body><main class="container">\n<!-- AXON_BOOTSTRAP_TRACE_START -->\n' + ev_tag + b"</main></body></html>",
            ),
            (
                "reversed markers",
                b'<html><body><main class="container">\n<!-- AXON_BOOTSTRAP_TRACE_END -->\n<!-- AXON_BOOTSTRAP_TRACE_START -->\n'
                + ev_tag
                + b"</main></body></html>",
            ),
            (
                "marker not right after main",
                b'<html><body><main class="container"><div>in between</div><!-- AXON_BOOTSTRAP_TRACE_START -->'
                b'<details id="axonBootstrapTrace"><script type="application/json" id="axonBootstrapTraceData">[]</script></details>'
                b"<!-- AXON_BOOTSTRAP_TRACE_END -->"
                + ev_tag
                + b"</main></body></html>",
            ),
            (
                "stray trace data without markers",
                b'<html><body><main class="container"><script type="application/json" id="axonBootstrapTraceData">[]</script>'
                + ev_tag
                + b"</main></body></html>",
            ),
            (
                "missing details close inside markers",
                b'<html><body><main class="container">\n<!-- AXON_BOOTSTRAP_TRACE_START -->\n'
                b'<details id="axonBootstrapTrace"><script type="application/json" id="axonBootstrapTraceData">[]</script>'
                b"\n<!-- AXON_BOOTSTRAP_TRACE_END -->"
                + ev_tag
                + b"</main></body></html>",
            ),
            (
                "duplicate start/end markers",
                b'<html><body><main class="container">\n<!-- AXON_BOOTSTRAP_TRACE_START --><!-- AXON_BOOTSTRAP_TRACE_END -->'
                b"<!-- AXON_BOOTSTRAP_TRACE_START --><!-- AXON_BOOTSTRAP_TRACE_END -->"
                + ev_tag
                + b"</main></body></html>",
            ),
        ]

        for label, html_bytes in malformed_pages:
            with self.subTest(case=label):
                self._write_board(events=[], body=html_bytes)
                with self.assertRaises(ValueError):
                    bootstrap_trace.apply_trace_record(rec)
                self.assertEqual(self.page.read_bytes(), html_bytes)

    def test_mismatched_history_refused(self):
        ev1 = _sample_event("20260401-100000-aaaa1111", "事件一")
        ev2 = _sample_event("20260401-110000-bbbb2222", "事件二")
        rec = _sample_record()

        # Case 1: journal has an extra event not in page
        original = self._write_board([ev1])
        with self.log.open("ab") as f:
            f.write(json.dumps(ev2, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n")
        with self.assertRaisesRegex(ValueError, "历史不一致"):
            bootstrap_trace.apply_trace_record(rec)
        self.assertEqual(self.page.read_bytes(), original)

        # Case 2: journal missing while page has events
        original = self._write_board([ev1])
        self.log.unlink()
        with self.assertRaisesRegex(ValueError, "历史不一致"):
            bootstrap_trace.apply_trace_record(rec)
        self.assertEqual(self.page.read_bytes(), original)

        # Case 3: divergent event content
        original = self._write_board([ev1])
        self.log.write_bytes(
            json.dumps(ev2, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
        )
        with self.assertRaisesRegex(ValueError, "历史不一致"):
            bootstrap_trace.apply_trace_record(rec)
        self.assertEqual(self.page.read_bytes(), original)

    def test_escaping_untrusted_content(self):
        self._write_board([_sample_event()])
        hostile = _sample_record(
            id='boot-xss-1',
            title='<script>alert("xss")</script> & "quote"',
            tests='</script><!-- AXON_BOOTSTRAP_TRACE_END --><img src=x onerror=alert(1)>',
            evidence='<main class="container"></details>',
            runtime="win' & <test>",
            scoreNote='<svg onload="alert(1)">',
        )
        bootstrap_trace.apply_trace_record(hostile)
        raw_bytes = self.page.read_bytes()
        text = raw_bytes.decode("utf-8")

        # Raw hostile tags must never appear unescaped in HTML or JSON
        self.assertNotIn('<script>alert("xss")</script>', text)
        self.assertNotIn("<img src=x onerror=alert(1)>", text)
        self.assertNotIn('<svg onload="alert(1)">', text)
        self.assertIn("&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt;", text)
        self.assertIn("\\u003c/script\\u003e\\u003c!-- AXON_BOOTSTRAP_TRACE_END --\\u003e", text)
        # Markers and <main class="container"> must still appear exactly once
        self.assertEqual(raw_bytes.count(bootstrap_trace.START_MARKER), 1)
        self.assertEqual(raw_bytes.count(bootstrap_trace.END_MARKER), 1)
        self.assertEqual(raw_bytes.count(bootstrap_trace.MAIN_OPEN), 1)

        # Subsequent record must still parse and append cleanly
        rec2 = _sample_record(id="boot-xss-2", title="正常第二条")
        res2 = bootstrap_trace.apply_trace_record(rec2)
        self.assertEqual(res2["count"], 2)

    def test_preserves_unrelated_bytes_json_and_events(self):
        events = [_sample_event("20260401-100000-aaaa1111"), _sample_event("20260401-110000-bbbb2222")]
        sentinel_prefix = b"<!-- RAW-PREFIX:\xff\xfe\x00KEEP -->\r\n"
        sentinel_suffix = b"\r\n<!-- RAW-SUFFIX:\x80\x81UNTOUCHED -->\r\n"
        original = self._write_board(
            events=events,
            extra_prefix=sentinel_prefix,
            extra_suffix=sentinel_suffix,
        )
        original_log = self.log.read_bytes()
        main_end = original.index(bootstrap_trace.MAIN_OPEN) + len(bootstrap_trace.MAIN_OPEN)
        expected_prefix = original[:main_end]
        expected_suffix = original[main_end:]

        bootstrap_trace.apply_trace_record(_sample_record(id="boot-001"))
        bootstrap_trace.apply_trace_record(_sample_record(id="boot-002", title="第二条"))

        updated = self.page.read_bytes()
        self.assertTrue(updated.startswith(expected_prefix))
        self.assertTrue(updated.endswith(expected_suffix))
        self.assertIn(b'id="otherAppConfig">{"keep":true,"n":42}</script>', updated)
        self.assertEqual(self.log.read_bytes(), original_log)

        am = bootstrap_trace.load_axon_memory()
        self.assertEqual(am.decode(updated)[1], events)

    def test_backup_before_atomic_replacement_and_exclusive_lock(self):
        original = self._write_board([_sample_event()])
        am = bootstrap_trace.load_axon_memory()
        call_order = []
        real_replace = os.replace
        real_exclusive = am.exclusive

        def tracked_exclusive():
            call_order.append("exclusive_enter")
            cm = real_exclusive()

            class _Wrap:
                def __enter__(self_inner):
                    return cm.__enter__()

                def __exit__(self_inner, exc_type, exc, tb):
                    call_order.append("exclusive_exit")
                    return cm.__exit__(exc_type, exc, tb)

            return _Wrap()

        def spy_replace(src, dst):
            backups = list((self.archive / "backups").glob("Axon-Rust.*.html.bak"))
            self.assertEqual(len(backups), 1, "backup must exist before os.replace")
            self.assertEqual(backups[0].read_bytes(), original)
            self.assertTrue(Path(src).name.startswith(".axon-trace-"))
            self.assertEqual(Path(src).parent, self.root)
            self.assertEqual(Path(dst), self.page)
            call_order.append("replace")
            return real_replace(src, dst)

        am.exclusive = tracked_exclusive
        with mock.patch.object(bootstrap_trace.os, "replace", side_effect=spy_replace):
            res = bootstrap_trace.apply_trace_record(_sample_record(), axon_memory=am)

        self.assertEqual(call_order, ["exclusive_enter", "replace", "exclusive_exit"])
        self.assertTrue(res["backup"].is_file())
        self.assertEqual(res["backup"].read_bytes(), original)
        # No leftover temp files
        self.assertEqual(list(self.root.glob(".axon-trace-*")), [])

    def test_isolated_mode_cli_execution(self):
        self._write_board([_sample_event()])
        rec_path = self.root / "record.json"
        rec_path.write_text(json.dumps(_sample_record(), ensure_ascii=False), encoding="utf-8")

        env = os.environ.copy()
        env["AXON_MEMORY_DIR"] = str(self.root)
        cmd = [sys.executable, "-I", "-B", "-X", "utf8", str(SCRIPT_PATH), "--input", str(rec_path)]

        # 1. First run under -I succeeds even from outside repo root
        proc1 = subprocess.run(cmd, cwd=str(self.root), env=env, capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(proc1.returncode, 0, msg=proc1.stderr)
        self.assertIn("OK", proc1.stdout)

        # 2. Identical rerun is a no-op
        proc2 = subprocess.run(cmd, cwd=str(self.root), env=env, capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(proc2.returncode, 0, msg=proc2.stderr)
        self.assertIn("NOOP", proc2.stdout)

        # 3. Conflicting ID fails non-zero
        conflict_path = self.root / "conflict.json"
        conflict_path.write_text(
            json.dumps(_sample_record(title="不同标题"), ensure_ascii=False), encoding="utf-8"
        )
        proc3 = subprocess.run(
            [sys.executable, "-I", "-B", "-X", "utf8", str(SCRIPT_PATH), "--input", str(conflict_path)],
            cwd=str(self.root),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        self.assertNotEqual(proc3.returncode, 0)
        self.assertIn("冲突", proc3.stderr)

        # 4. Invalid JSON constant (NaN) fails non-zero
        bad_json = self.root / "bad.json"
        bad_json.write_text(
            json.dumps(_sample_record(id="boot-bad")).replace("7.5", "NaN"), encoding="utf-8"
        )
        proc4 = subprocess.run(
            [sys.executable, "-I", "-B", "-X", "utf8", str(SCRIPT_PATH), "--input", str(bad_json)],
            cwd=str(self.root),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        self.assertNotEqual(proc4.returncode, 0)


if __name__ == "__main__":
    unittest.main()
