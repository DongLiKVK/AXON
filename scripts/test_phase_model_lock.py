"""Offline acceptance. Run from the worktree root after cargo build -p axon-cli."""
import http.client
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BIN = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(
    "target/debug/axon" + (".exe" if os.name == "nt" else "")
).resolve()
MODEL = "local-exact"
PLAN = json.dumps({"maxRetries": 1, "tasks": [{"taskId": "first", "prompt": "answer briefly"}]})
GOAL = dict(mode="plan", goal="offline check", acceptanceCriteria=["done"],
            maxCostTier="free_pool", plannerModel=MODEL, workerModel=MODEL,
            lockWorkerModel=True, maxRetries=1, maxTotalTokens=160)


class Counter(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/mcp":
            self.server.sent.append(req["params"]["name"])
            summary = {"freeReadonlyIdle": 1, "readyForDispatch": True}
            data = json.dumps({"ok": True, "pool": {"summary": summary}})
            self.respond({"jsonrpc": "2.0", "id": req["id"],
                          "result": {"content": [{"type": "text", "text": data}]}})
            return
        i = len(self.server.sent)
        self.server.sent.append(req["model"])
        steps = self.server.steps
        text, tokens, finish, model = steps[min(i, len(steps) - 1)]
        reply = {"id": "offline", "object": "chat.completion", "model": model,
                 "choices": [{"index": 0, "finish_reason": finish,
                              "message": {"role": "assistant", "content": text}}]}
        if finish == "tool_calls":
            reply["choices"][0]["message"] = {"role": "assistant", "content": None,
                "tool_calls": [{"id": "edit1", "type": "function", "function": {
                    "name": "edit_file", "arguments": json.dumps({
                        "mode": "write", "path": "sample.txt", "content": "new text\n"})}}]}
        if tokens is not None:
            reply["usage"] = {"prompt_tokens": tokens - 1,
                              "completion_tokens": 1, "total_tokens": tokens}
        self.respond(reply)

    def respond(self, reply):
        data = json.dumps(reply).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def step(text=PLAN, tokens=175, finish="stop", model=MODEL):
    return text, tokens, finish, model


@contextmanager
def backend(root, port, external, env):
    if external == "legacy":
        yield ["--pool-port", str(port)]
        return
    if not external:
        yield ["--free-model", f"{port}/{MODEL}"]
        return
    config = root / "pool.toml"
    config.write_text(f"""
[policy]
max_cost_tier = "free_pool"
allow_external_writer = true
max_global_concurrency = 1
host_guard_enabled = false
http_proxy_mode = "direct"
[[endpoints]]
id = "only-local"
family = "local"
base_url = "http://127.0.0.1:{port}/v1"
model = "local-default"
allowed_models = ["local-default", "{MODEL}"]
cost_tier = "free_pool"
max_concurrency = 1
allow_private_network = true
supports_tools = true
""", encoding="utf8")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        rpc = sock.getsockname()[1]
    with subprocess.Popen([BIN, "daemon", "serve", "--host", "127.0.0.1",
                           "--port", str(rpc), "--no-probe", "--allow-writer", "--config", config,
                           "--db", root / "only.db", "--state-dir", root,
                           "--worktree-dir", root / "wt"], env=env,
                          stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as proc:
        try:
            for _ in range(150):
                if proc.poll() is not None:
                    raise RuntimeError(proc.stderr.read().decode(errors="replace")[:500])
                try:
                    with socket.create_connection(("127.0.0.1", rpc), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                raise RuntimeError("isolated daemon did not start")
            yield ["--pool-port", str(rpc)]
        finally:
            if proc.poll() is None:
                try:
                    subprocess.run([BIN, "daemon", "stop", "--port", str(rpc),
                                    "--state-dir", root], env=env, check=True,
                                   capture_output=True, timeout=10)
                    proc.wait(timeout=10)
                finally:
                    if proc.poll() is None:
                        proc.terminate()
                        proc.wait(timeout=10)


def isolated_env(tmp):
    env = {k: v for k, v in os.environ.items()
           if k.upper() in {"SYSTEMROOT", "WINDIR", "PATH", "PATHEXT", "COMSPEC"}}
    env.update(LOCALAPPDATA=tmp, HOME=tmp, USERPROFILE=tmp, TEMP=tmp, TMP=tmp, NO_PROXY="*")
    return env


def run(external, args, steps, writer=False):
    with tempfile.TemporaryDirectory(dir="target") as tmp:
        root = Path(tmp).resolve()
        env = isolated_env(tmp)
        workspace = root / "fixture"
        workspace.mkdir()
        if writer:
            (workspace / "sample.txt").write_text("original", encoding="utf8")
            for command in (["init", "-q"], ["add", "sample.txt"],
                            ["-c", "user.name=Fixture", "-c", "user.email=fixture@invalid",
                             "commit", "-qm", "fixture"]):
                subprocess.run(["git", "-c", "core.hooksPath=/dev/null", *command],
                               cwd=workspace, env=env, check=True)
        with ThreadingHTTPServer(("127.0.0.1", 0), Counter) as server:
            server.sent, server.steps = [], steps
            threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
            try:
                with backend(root, server.server_port, external, env) as options:
                    if writer:
                        options.append("--allow-writer" if external else "--native-writer")
                    messages = [{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                                {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                                 "params": {"name": "axon_phase", "arguments": args}}]
                    result = subprocess.run(
                        [BIN, "mcp", "--workspace", workspace, *options], env=env,
                        input="".join(json.dumps(m) + "\n" for m in messages),
                        text=True, encoding="utf8", capture_output=True, timeout=30, check=True)
                    r = json.loads(result.stdout.splitlines()[-1])["result"]
                    report = r.get("structuredContent", r)
                    if writer:
                        assert (workspace / "sample.txt").read_text() == "original"
                        if report.get("status") == "completed":
                            tree = Path(report["tasks"][0]["receipt"]["worktreePath"])
                            assert tree.resolve().is_relative_to(root) and tree != workspace
                            assert (tree / "sample.txt").read_text().strip() == "new text"
                    return server.sent, report
            finally:
                server.shutdown()
                if writer and os.name == "nt":
                    time.sleep(0.3)  # Let Git for Windows release fixture handles.


def writer_case(external, cap=160, model=MODEL, reply=MODEL):
    plan = json.dumps({"tasks": [{"taskId": "write", "role": "writer",
                                  "prompt": "update sample", "ownedFiles": ["sample.txt"]}]})
    goal = dict(GOAL, writableFiles=["sample.txt"], maxTotalTokens=cap,
                workerModel=model, maxRetries=0)
    edit = json.dumps({"files": [{"path": "sample.txt", "content": "new text"}]})
    steps = [step(plan, 40), step(edit, 50, "tool_calls" if external else "stop", reply)]
    if external:
        steps.append(step("done", 20))
    return run(external, goal, steps, True)


def protocol_rejection():
    """A dropped or inconsistent model must not reach the provider."""
    with tempfile.TemporaryDirectory(dir="target") as tmp:
        root = Path(tmp).resolve()
        with ThreadingHTTPServer(("127.0.0.1", 0), Counter) as server:
            server.sent, server.steps = [], [step()]
            threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
            try:
                with backend(root, server.server_port, True, isolated_env(tmp)) as opts:
                    for fields in [{"exactModel": MODEL},
                                   {"exactModel": MODEL, "model": "local-default"},
                                   {"exactModel": "missing", "model": "missing"},
                                   {"exactModel": MODEL, "model": MODEL,
                                    "excludeSlots": ["only-local"]}]:
                        args = {"prompt": "check", "async": False, "role": "readonly",
                                "maxCostTier": "free_pool", **fields}
                        body = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                "params": {"name": "axon_dispatch", "arguments": args}}
                        conn = http.client.HTTPConnection("127.0.0.1", int(opts[1]), timeout=10)
                        try:
                            conn.request("POST", "/mcp", json.dumps(body),
                                         {"Content-Type": "application/json"})
                            r = json.loads(conn.getresponse().read())
                            assert r["result"]["isError"] is True and not server.sent, r
                        finally:
                            conn.close()
            finally:
                server.shutdown()
    print("daemon rejected four invalid dispatches before any model call")


def main():
    protocol_rejection()
    sent, report = run("legacy", GOAL, [])
    assert sent == ["axon_status"] and report["status"] == "failed", report
    print("legacy daemon stopped at capability discovery")
    for external in (False, True):
        for name, args, steps, calls, tokens, status in [
            ("missing", dict(GOAL, plannerModel="missing"), [step()], 0, 0, "failed"),
            ("missing-worker", dict(GOAL, workerModel="missing"), [step()], 0, 0, "failed"),
            ("conflict", GOAL, [step(PLAN.replace('"first"', '"first","model":"other"'), 30)],
             1, 30, "failed"),
            ("limit", GOAL, [step()], 1, 175, "stopped"),
            ("success", GOAL, [step(tokens=40), step("ok", 50)], 2, 90, "completed"),
            ("bad-plan", GOAL, [step("bad", 30)], 1, 30, "failed"),
            ("wrong-reply", GOAL, [step(tokens=30, model="other")], 1, 30, "failed"),
            ("wrong-worker", GOAL, [step(tokens=40), step("ok", 30, model="other")],
             2, 70, "failed"),
            ("retry-limit", GOAL, [step(tokens=40), step("bad", 120, "length")],
             2, 160, "stopped"),
            ("unknown", GOAL, [step(tokens=None)], 1, 0, "stopped"),
        ]:
            sent, report = run(external, args, steps)
            print("external" if external else "native", name, sent, report.get("status"),
                  report.get("totalTokensUsed"), flush=True)
            assert sent == [MODEL] * calls, report
            assert report["totalTokensUsed"] == tokens and report["status"] == status, report
            assert report["verified"] is False
            assert report["usageComplete"] == (name != "unknown")
        for name, opts, calls, tokens, status in [
            ("write", {}, 3 if external else 2, 110 if external else 90, "completed"),
            ("wrong-write", {"reply": "other"}, 2, 90, "failed"),
        ]:
            sent, report = writer_case(external, **opts)
            print("external" if external else "native", name, sent, report["status"],
                  report["totalTokensUsed"], flush=True)
            assert sent == [MODEL] * calls, report
            assert report["totalTokensUsed"] == tokens and report["status"] == status, report
    sent, report = writer_case(True, cap=90)
    assert sent == [MODEL, MODEL] and report["status"] == "stopped", report
    assert report["totalTokensUsed"] == 90 and report["usageComplete"], report
    print("external writer stopped before next turn at 90")
    for external in (False, True):
        sent, report = run(external, GOAL, [step(tokens=20), step("bad", 30, "length"),
                                            step("ok", 40)])
        assert sent == [MODEL] * 3 and report["status"] == "completed", report
        assert report["totalTokensUsed"] == 90 and report["tasks"][0]["attempts"] == 2
        print("external" if external else "native", "retry charged 20 + 30 + 40")


if __name__ == "__main__":
    main()
