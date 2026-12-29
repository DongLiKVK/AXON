"""Offline black-box test suite for Synoe Phase 0.5 R11 (version: 2, editMode: replace, precision secret_guard)."""

import hashlib
import json
import os
import secrets
import subprocess
import sys
import tempfile
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
EXE = Path(
    sys.argv[1] if len(sys.argv) > 1 else "target/debug/axon.exe"
).resolve()
PATH_MATCH_RS = (
    REPO_ROOT / "crates" / "axon-cli" / "src" / "hook_cmd" / "source_guard" / "path_match.rs"
).read_text(encoding="utf-8")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def git(repo: Path, env: dict, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-c", "core.hooksPath=/dev/null", "-c", "core.autocrlf=false", *args],
        cwd=repo,
        env=env,
        text=True,
    ).strip()


def isolated_env(root: Path) -> dict:
    env = {
        k: v
        for k, v in os.environ.items()
        if k.upper()
        in {"SYSTEMROOT", "WINDIR", "PATH", "PATHEXT", "COMSPEC", "SYSTEMDRIVE"}
    }
    env.update(
        HOME=str(root),
        USERPROFILE=str(root),
        TEMP=str(root),
        TMP=str(root),
        LOCALAPPDATA=str(root),
        APPDATA=str(root),
        GIT_CONFIG_NOSYSTEM="1",
        GIT_CONFIG_GLOBAL=os.devnull,
        GIT_ALLOW_PROTOCOL="",
        NO_PROXY="*",
        AXON_MCP_TOKEN="private-test-marker",
    )
    return env


def invoke_lan(repo: Path, env: dict, inventory: Path, name: str, args: dict) -> dict:
    messages = [
        {"id": 1, "method": "initialize", "params": {}},
        {"method": "notifications/initialized"},
        {"id": 2, "method": "tools/call", "params": {"name": name, "arguments": args}},
    ]
    run = subprocess.run(
        [str(EXE), "mcp", "--workspace", str(repo), "--checked-lan", str(inventory)],
        cwd=str(repo.parent),
        env=env,
        input="".join(json.dumps(dict(jsonrpc="2.0", **m)) + "\n" for m in messages),
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=60,
    )
    assert run.returncode == 0, run.stderr
    result = json.loads(run.stdout.splitlines()[-1])
    return result.get("result", {}).get("structuredContent", result)


def preview_args(args: dict) -> dict:
    return {
        "preview": {
            "phaseId": args["frozenContext"]["phaseId"],
            "plannerModel": args["plannerModel"],
            "workerModel": args["workerModel"],
        }
    }


class MockLan(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_json(self, data: dict):
        assert "Authorization" not in self.headers
        buf = json.dumps(data).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Length", str(len(buf)))
        self.end_headers()
        self.wfile.write(buf)

    def do_GET(self):
        assert self.path in ("/api/tags", "/api/ps")
        s = self.server
        m = {
            "name": "mock:9b",
            "model": "mock:9b",
            "digest": s.digest,
            "size": 5000000000,
            "details": {"format": "gguf"},
        }
        self.send_json({"models": [m]})

    def do_POST(self):
        assert self.path == "/api/chat"
        s = self.server
        body = self.rfile.read(int(self.headers["Content-Length"]))
        q = json.loads(body)
        s.calls.append((q, body))
        content = s.respond(q)
        data = {
            "model": "mock:9b",
            "done": True,
            "done_reason": "stop",
            "message": {"role": "assistant", "content": content},
            "prompt_eval_count": 60,
            "eval_count": 20,
        }
        self.send_json(data)


def run_lan_case(
    name: str,
    input_text: str,
    target_rel: str = "out.rs",
    target_bytes: bytes = b"fn demo() -> u32 {\n    let a = 1;\n    let b = 2;\n    a + b\n}\n",
    pin_overrides: dict | None = None,
    goal_overrides: dict | None = None,
    planner_reply=None,
    writer_reply=None,
    expected_counts=(1, 1),
    expected_status="completed",
    expected_reason_substr: str | None = None,
    verify_fn=None,
):
    tmp_base = Path("target")
    tmp_base.mkdir(parents=True, exist_ok=True)
    with (
        tempfile.TemporaryDirectory(dir=tmp_base, ignore_cleanup_errors=True) as tmp,
        ThreadingHTTPServer(("127.0.0.1", 0), MockLan) as a,
        ThreadingHTTPServer(("127.0.0.1", 0), MockLan) as b,
    ):
        root = Path(tmp).resolve()
        repo = root / "repo"
        repo.mkdir()
        env = isolated_env(root)
        ctx_bytes = input_text.encode("utf-8")
        (repo / "input.txt").write_bytes(ctx_bytes)
        target_file = repo / target_rel
        target_file.parent.mkdir(parents=True, exist_ok=True)
        target_file.write_bytes(target_bytes)
        (repo / "never.txt").write_text("forbidden-file", encoding="utf-8")
        git(repo, env, "init", "-q")
        git(repo, env, "config", "core.autocrlf", "false")
        git(repo, env, "add", ".")
        git(
            repo,
            env,
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@invalid",
            "commit",
            "-qm",
            "baseline",
        )
        head = git(repo, env, "rev-parse", "HEAD")

        pin = {
            "version": 2,
            "phaseId": str(uuid.uuid4()),
            "baseHead": head,
            "sha256": [sha(ctx_bytes)],
            "editMode": "replace",
            "plannerMaxTokens": 384,
            "writerMaxTokens": 1024,
            "maxTokens": 1024,
            "timeoutMs": 10000,
            "think": False,
        }
        if pin_overrides:
            for k, v in pin_overrides.items():
                if v is None:
                    pin.pop(k, None)
                else:
                    pin[k] = v

        args = {
            "mode": "plan",
            "goal": "Fix target cleanly",
            "acceptanceCriteria": ["Apply minimal surgical edit"],
            "maxCostTier": "free_pool",
            "plannerModel": "mock:9b",
            "workerModel": "mock:9b",
            "lockWorkerModel": True,
            "maxRetries": 0,
            "maxTasks": 1,
            "maxTotalTokens": 12288,
            "contextFiles": ["input.txt"],
            "writableFiles": [target_rel],
            "frozenContext": pin,
        }
        if goal_overrides:
            args.update(goal_overrides)

        inv = root / "routes.json"
        rows = []
        for i, s in enumerate((a, b)):
            s.calls = []
            s.digest = sha(f"node-{i}".encode())
            s.respond = lambda q: "{}"
            rows.append(
                {
                    "node": f"n{i}",
                    "address": f"127.0.0.1:{s.server_port}",
                    "model": "mock:9b",
                    "digest": s.digest,
                }
            )
            threading.Thread(target=s.serve_forever, args=(0.01,), daemon=True).start()
        try:
            catalog = {
                "version": 1,
                "mode": "loopback-test",
                "tier": "free_pool",
                "nodes": rows,
            }
            inv.write_text(json.dumps(catalog), encoding="utf-8")
            p = invoke_lan(repo, env, inv, "axon_status", preview_args(args))
            assert p["readyForDispatch"] is True, p
            planner_srv, writer_srv = (
                (a, b) if p["placement"]["planner"]["node"] == "n0" else (b, a)
            )
            pin["placementSha256"] = p["placementSha256"]

            default_plan = json.dumps(
                {
                    "tasks": [
                        {
                            "taskId": "write",
                            "role": "writer",
                            "ownedFiles": [target_rel],
                            "prompt": "Update target cleanly.",
                        }
                    ],
                    "maxRetries": 0,
                }
            )
            default_write = json.dumps(
                {
                    "edits": [
                        {
                            "path": target_rel,
                            "old": "let a = 1;",
                            "new": "let a = 42;",
                        }
                    ]
                }
            )
            planner_srv.respond = (
                planner_reply if callable(planner_reply) else (lambda _q: planner_reply if planner_reply is not None else default_plan)
            )
            writer_srv.respond = (
                writer_reply if callable(writer_reply) else (lambda _q: writer_reply if writer_reply is not None else default_write)
            )

            r = invoke_lan(repo, env, inv, "axon_phase", args)
            counts = (len(planner_srv.calls), len(writer_srv.calls))
            assert counts == expected_counts, f"{name}: counts={counts} expected={expected_counts} r={r}"
            if expected_status == "reject":
                assert r.get("result", {}).get("isError") is True, f"{name}: expected reject, got {r}"
                if expected_reason_substr:
                    assert expected_reason_substr in json.dumps(r).lower(), f"{name}: {r}"
                assert not list(root.glob("axon-*/candidate"))
            else:
                assert r.get("status") == expected_status, f"{name}: status={r.get('status')} r={r}"
                if expected_reason_substr:
                    assert expected_reason_substr in r.get("terminationReason", "").lower(), f"{name}: {r}"
                if expected_status != "completed":
                    assert not list(root.glob("axon-*/candidate")), f"{name}: leaked candidate"
            assert target_file.read_bytes() == target_bytes, f"{name}: baseline mutated!"
            if verify_fn:
                verify_fn(
                    repo=repo,
                    env=env,
                    inv=inv,
                    args=args,
                    pin=pin,
                    report=r,
                    planner_calls=planner_srv.calls,
                    writer_calls=writer_srv.calls,
                    root=root,
                )
            print(f"PASS {name} counts={counts} status={r.get('status', 'reject')}", flush=True)
        finally:
            a.shutdown()
            b.shutdown()


def main():
    passed = 0

    # 1. Precision secret_guard ALLOW cases (including FULL 334-line path_match.rs)
    for cname, text in [
        ("guard-allow-backslash-replace", r'''let s = raw.replace('\\', "/");'''),
        ("guard-allow-format-drive", r'''let p = format!("{drive}:/");'''),
        ("guard-allow-https-url", "See https://example.com/docs and http://example.org/v1"),
    ]:
        run_lan_case(cname, text)
        passed += 1

    # Full 334-line path_match.rs as input + surgical replace on path_match.rs!
    assert len(PATH_MATCH_RS.splitlines()) >= 330
    def verify_path_match(report, planner_calls, writer_calls, **_kw):
        pq, _ = planner_calls[0]
        wq, _ = writer_calls[0]
        # Verify JSON Schema objects on LAN mode
        assert isinstance(pq["format"], dict) and pq["format"]["type"] == "object"
        assert pq["format"]["additionalProperties"] is False
        assert pq["format"]["properties"]["tasks"]["minItems"] == 1
        assert pq["format"]["properties"]["tasks"]["maxItems"] == 1
        assert pq["format"]["properties"]["tasks"]["items"]["properties"]["role"]["enum"] == ["writer"]
        assert isinstance(wq["format"], dict) and wq["format"]["required"] == ["edits"]
        assert wq["format"]["additionalProperties"] is False
        assert wq["format"]["properties"]["edits"]["items"]["required"] == ["path", "old", "new"]
        # Verify decoupled token budgets
        assert pq["options"]["num_predict"] == 384
        assert wq["options"]["num_predict"] == 1024
        assert 4096 <= pq["options"]["num_ctx"] <= 16384 and pq["options"]["num_ctx"] % 1024 == 0
        assert 4096 <= wq["options"]["num_ctx"] <= 16384 and wq["options"]["num_ctx"] % 1024 == 0
        # Verify candidate file edited surgically
        tree = Path(report["tasks"][0]["receipt"]["worktreePath"])
        edited = (tree / "crates/axon-cli/src/hook_cmd/source_guard/path_match.rs").read_text(encoding="utf-8")
        assert 'rest.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("unc/"))' in edited
        assert len(edited.splitlines()) == len(PATH_MATCH_RS.splitlines())

    run_lan_case(
        "v2-full-path-match-rs-replace",
        input_text=PATH_MATCH_RS,
        target_rel="crates/axon-cli/src/hook_cmd/source_guard/path_match.rs",
        target_bytes=PATH_MATCH_RS.encode("utf-8"),
        planner_reply=json.dumps(
            {
                "tasks": [
                    {
                        "taskId": "write",
                        "role": "writer",
                        "ownedFiles": ["crates/axon-cli/src/hook_cmd/source_guard/path_match.rs"],
                        "files": ["input.txt"],
                        "prompt": "Use UTF-8 safe prefix check for unc/.",
                    }
                ],
                "maxRetries": 0,
            }
        ),
        writer_reply=json.dumps(
            {
                "edits": [
                    {
                        "path": "crates/axon-cli/src/hook_cmd/source_guard/path_match.rs",
                        "old": 'if rest.len() >= 4 && rest[..4].eq_ignore_ascii_case("unc/") {',
                        "new": 'if rest.get(..4).is_some_and(|p| p.eq_ignore_ascii_case("unc/")) {',
                    }
                ]
            }
        ),
        verify_fn=verify_path_match,
    )
    passed += 1

    # 2. Precision secret_guard BLOCK cases
    bearer = "Authorization: Bearer " + secrets.token_hex(24)
    for cname, text in [
        ("guard-block-win-backslash", r"C:\Users\FakeAccount\a.log"),
        ("guard-block-win-forwardslash", "D:/DSH/secret"),
        ("guard-block-unc-share", r"\\server\share\a"),
        ("guard-block-device-ext", r"\\?\C:\a"),
        ("guard-block-device-pipe", r"\\.\pipe\a"),
        ("guard-block-home", "/home/u/a"),
        ("guard-block-tmp", "/tmp/a"),
        ("guard-block-file-uri", "file:///a"),
        ("guard-block-bearer", bearer),
    ]:
        run_lan_case(cname, text, expected_counts=(0, 0), expected_status="reject")
        passed += 1

    # 3. 16KB input acceptance (16384 ok, 16385 rejected)
    run_lan_case("v2-input-16384-ok", "a" * 16384)
    passed += 1
    run_lan_case(
        "v2-input-16385-reject",
        "a" * 16385,
        expected_counts=(0, 0),
        expected_status="reject",
        expected_reason_substr="16384",
    )
    passed += 1

    # 4. CRLF adaptation + markdown fence tolerance + omitted query/files/maxRetries + sequential multi-edit
    crlf_src = b"fn demo() -> u32 {\r\n    let a = 1;\r\n    let b = 2;\r\n    a + b\r\n}\r\n"
    fenced_plan = (
        "```json\n"
        + json.dumps(
            {
                "tasks": [
                    {
                        "taskId": "write",
                        "role": "writer",
                        "ownedFiles": ["out.rs"],
                        "prompt": "Change a and b.",
                    }
                ]
            }
        )
        + "\n```"
    )
    fenced_edits = (
        "```json\n"
        + json.dumps(
            {
                "edits": [
                    {
                        "path": "out.rs",
                        "old": "fn demo() -> u32 {\n    let a = 1;",
                        "new": "fn demo() -> u32 {\n    let a = 10;",
                    },
                    {
                        "path": "out.rs",
                        "old": "    let b = 2;\n    a + b",
                        "new": "    let b = 20;\n    a + b",
                    },
                ]
            }
        )
        + "\n```"
    )
    def verify_crlf(report, **_kw):
        tree = Path(report["tasks"][0]["receipt"]["worktreePath"])
        assert (tree / "out.rs").read_bytes() == (
            b"fn demo() -> u32 {\r\n    let a = 10;\r\n    let b = 20;\r\n    a + b\r\n}\r\n"
        )

    run_lan_case(
        "v2-crlf-fence-omitted-fields-multiedit",
        "update demo",
        target_bytes=crlf_src,
        planner_reply=fenced_plan,
        writer_reply=fenced_edits,
        verify_fn=verify_crlf,
    )
    passed += 1

    # 5. editMode: "full" on version: 2 verifies writer full schema & fence tolerance
    def verify_full_schema(report, writer_calls, **_kw):
        wq, _ = writer_calls[0]
        assert isinstance(wq["format"], dict) and wq["format"]["required"] == ["files"]
        assert wq["format"]["properties"]["files"]["items"]["required"] == ["path", "content"]
        tree = Path(report["tasks"][0]["receipt"]["worktreePath"])
        assert (tree / "out.rs").read_text(encoding="utf-8") == "fn demo() -> u32 { 99 }\n"

    run_lan_case(
        "v2-editmode-full-schema",
        "rewrite out.rs",
        pin_overrides={"editMode": "full", "plannerMaxTokens": 256, "writerMaxTokens": 512},
        writer_reply="```\n" + json.dumps({"files": [{"path": "out.rs", "content": "fn demo() -> u32 { 99 }\n"}]}) + "\n```",
        verify_fn=verify_full_schema,
    )
    passed += 1

    # 6. Replace error cases: 0-match, duplicate-match, old == new, out-of-scope
    run_lan_case(
        "v2-replace-0-match-reject",
        "fix",
        writer_reply=json.dumps({"edits": [{"path": "out.rs", "old": "nonexistent", "new": "x"}]}),
        expected_status="failed",
        expected_reason_substr="replacement target not found",
    )
    passed += 1

    dup_src = b"fn f() {\n    let x = 1;\n    let y = 1;\n}\n"
    run_lan_case(
        "v2-replace-ambiguous-reject",
        "fix",
        target_bytes=dup_src,
        writer_reply=json.dumps({"edits": [{"path": "out.rs", "old": "= 1;", "new": "= 2;"}]}),
        expected_status="failed",
        expected_reason_substr="replacement target ambiguous",
    )
    passed += 1

    run_lan_case(
        "v2-replace-noop-reject",
        "fix",
        writer_reply=json.dumps({"edits": [{"path": "out.rs", "old": "let a = 1;", "new": "let a = 1;"}]}),
        expected_status="failed",
        expected_reason_substr="writer edit no-op",
    )
    passed += 1

    run_lan_case(
        "v2-replace-out-of-scope-reject",
        "fix",
        writer_reply=json.dumps({"edits": [{"path": "never.txt", "old": "forbidden", "new": "pwn"}]}),
        expected_status="failed",
        expected_reason_substr="outside ownedfiles",
    )
    passed += 1

    # 7. Planner strictness on v2 (non-empty query, maxRetries != 0, private path in prompt, unauthorized files, model drift)
    for cname, bad_plan in [
        (
            "v2-planner-nonempty-query",
            {"tasks": [{"taskId": "write", "role": "writer", "ownedFiles": ["out.rs"], "query": "leak", "prompt": "ok"}], "maxRetries": 0},
        ),
        (
            "v2-planner-nonzero-retries",
            {"tasks": [{"taskId": "write", "role": "writer", "ownedFiles": ["out.rs"], "prompt": "ok"}], "maxRetries": 1},
        ),
        (
            "v2-planner-private-prompt",
            {"tasks": [{"taskId": "write", "role": "writer", "ownedFiles": ["out.rs"], "prompt": "Read C:\\Users\\FakeAccount\\secret.txt"}], "maxRetries": 0},
        ),
        (
            "v2-planner-unauthorized-file",
            {"tasks": [{"taskId": "write", "role": "writer", "ownedFiles": ["out.rs"], "files": ["never.txt"], "prompt": "ok"}], "maxRetries": 0},
        ),
        (
            "v2-planner-model-drift",
            {"tasks": [{"taskId": "write", "role": "writer", "ownedFiles": ["out.rs"], "model": "evil:7b", "prompt": "ok"}], "maxRetries": 0},
        ),
    ]:
        run_lan_case(
            cname,
            "fix",
            planner_reply=json.dumps(bad_plan),
            expected_counts=(1, 0),
            expected_status="failed",
        )
        passed += 1

    # 8. version: 1 strictly rejects v2-only fields, and invalid v2 fields are rejected
    for cname, overrides in [
        ("v1-rejects-editMode", {"version": 1, "editMode": "replace", "plannerMaxTokens": None, "writerMaxTokens": None}),
        ("v1-rejects-plannerMaxTokens", {"version": 1, "editMode": None, "plannerMaxTokens": 384, "writerMaxTokens": None}),
        ("v1-rejects-writerMaxTokens", {"version": 1, "editMode": None, "plannerMaxTokens": None, "writerMaxTokens": 1024}),
        ("v2-rejects-bad-editMode", {"version": 2, "editMode": "patch"}),
        ("v2-rejects-zero-plannerMaxTokens", {"version": 2, "plannerMaxTokens": 0}),
    ]:
        run_lan_case(
            cname,
            "fix",
            pin_overrides=overrides,
            expected_counts=(0, 0),
            expected_status="reject",
        )
        passed += 1

    # 9. version: 1 backward compatibility check (format == "json" string)
    def verify_v1_format(planner_calls, writer_calls, **_kw):
        assert planner_calls[0][0]["format"] == "json"
        assert writer_calls[0][0]["format"] == "json"

    run_lan_case(
        "v1-compat-format-json",
        "fix",
        pin_overrides={"version": 1, "editMode": None, "plannerMaxTokens": None, "writerMaxTokens": None, "maxTokens": 512},
        writer_reply=json.dumps({"files": [{"path": "out.rs", "content": "fn demo() -> u32 { 7 }\n"}]}),
        verify_fn=verify_v1_format,
    )
    passed += 1

    # 10. Replay & tamper rejection on version: 2
    def verify_replay_and_tamper(repo, env, inv, args, pin, report, planner_calls, writer_calls, **_kw):
        def assert_rejected():
            res = invoke_lan(repo, env, inv, "axon_phase", args)
            assert res.get("result", {}).get("isError") is True, res

        # Re-invoking without resumeReceiptSha256 must be rejected
        assert_rejected()
        # Re-invoking with valid resumeReceiptSha256 replays with 0 new tokens & 0 extra POSTs
        pin["resumeReceiptSha256"] = report["receiptSha256"]
        replayed = invoke_lan(repo, env, inv, "axon_phase", args)
        assert replayed["replayed"] is True and replayed["newTokensUsed"] == 0
        assert replayed["totalTokensUsed"] == report["totalTokensUsed"]

        # Mutating any bound field must be rejected
        for container, key, val in [
            (pin, "editMode", "full"),
            (pin, "plannerMaxTokens", 512),
            (pin, "writerMaxTokens", 2048),
            (pin, "think", True),
            (args, "goal", "Tampered goal"),
            (pin, "baseHead", "1" * 40),
            (pin, "resumeReceiptSha256", "f" * 64),
        ]:
            prev = container[key]
            container[key] = val
            assert_rejected()
            container[key] = prev

        # Mutating candidate file on disk must be rejected
        tree = Path(report["tasks"][0]["receipt"]["worktreePath"])
        orig_cand = (tree / "out.rs").read_bytes()
        (tree / "out.rs").write_bytes(orig_cand + b"// tampered\n")
        assert_rejected()
        (tree / "out.rs").write_bytes(orig_cand)

        # Mutating saved receipt on disk must be rejected
        saved = repo / ".git" / f"axon-frozen-{pin['phaseId']}.receipt"
        saved.write_bytes(saved.read_bytes() + b" ")
        assert_rejected()

        assert len(planner_calls) == 1 and len(writer_calls) == 1

    run_lan_case(
        "v2-replay-and-tamper-rejection",
        "fix",
        verify_fn=verify_replay_and_tamper,
    )
    passed += 1

    print(f"ALL {passed} R11 v2 black-box checks PASSED", flush=True)


if __name__ == "__main__":
    main()
