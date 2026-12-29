"""Offline black-box placement tests. No model downloads, no real LAN."""

import hashlib, json, os, subprocess, sys, tempfile, threading, uuid
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

exe = Path(sys.argv[1] if len(sys.argv) > 1 else "target/debug/axon.exe").resolve()


def sha(b):
    return hashlib.sha256(b).hexdigest()


def git(repo, env, *args):
    return subprocess.check_output(
        ["git", "-c", "core.hooksPath=/dev/null", "-c", "core.autocrlf=false", *args],
        cwd=repo,
        env=env,
        text=True,
    ).strip()


def fixture(root, model, source, goal, name="out.txt"):
    repo = root / "repo"
    repo.mkdir()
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
        AXON_MCP_TOKEN="private-test-marker",
    )
    (repo / "input.txt").write_bytes(source.encode())
    (repo / name).write_text("original")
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
        "initial",
    )
    pin = dict(
        version=1,
        phaseId=str(uuid.uuid4()),
        baseHead=git(repo, env, "rev-parse", "HEAD"),
        sha256=[sha(source.encode())],
        timeoutMs=10000,
        maxTokens=512,
        think=False,
    )
    args = dict(
        mode="plan",
        goal=goal,
        acceptanceCriteria=["Follow input.txt exactly"],
        maxCostTier="free_pool",
        plannerModel=model,
        workerModel=model,
        lockWorkerModel=True,
        maxRetries=0,
        maxTasks=1,
        maxTotalTokens=4096,
        contextFiles=["input.txt"],
        writableFiles=[name],
        frozenContext=pin,
    )
    return repo, env, args


def invoke(repo, env, inventory, name, args, invalid=False):
    messages = [
        dict(id=1, method="initialize", params={}),
        dict(method="notifications/initialized"),
        dict(id=2, method="tools/call", params=dict(name=name, arguments=args)),
    ]
    run = subprocess.run(
        [exe, "mcp", "--workspace", repo, "--checked-lan", inventory],
        cwd=repo.parent,
        env=env,
        input="".join(json.dumps(dict(jsonrpc="2.0", **m)) + "\n" for m in messages),
        text=True,
        encoding="utf8",
        capture_output=True,
        timeout=300,
    )
    if invalid:
        assert run.returncode != 0 and "127.0.0.1" not in run.stderr
        return
    assert run.returncode == 0, run.stderr
    result = json.loads(run.stdout.splitlines()[-1])
    return result.get("result", {}).get("structuredContent", result)


def preview(args):
    return dict(
        preview=dict(
            phaseId=args["frozenContext"]["phaseId"],
            plannerModel=args["plannerModel"],
            workerModel=args["workerModel"],
        )
    )


class Mock(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_json(self, data):
        assert "Authorization" not in self.headers
        buf = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(buf)))
        self.end_headers()
        self.wfile.write(buf)

    def do_GET(self):
        assert self.path in ("/api/tags", "/api/ps")
        s = self.server
        m = dict(
            name="mock:4b",
            model="mock:4b",
            digest=s.digest,
            size=4000000000,
            details=dict(format="gguf"),
        )
        if s.case == "remote":
            m["remote_host"] = "forbidden"
        if s.case == "ps" and self.path == "/api/ps" and s.writer:
            m["digest"] = "0" * 64
        self.send_json(dict(models=[m]))

    def do_POST(self):
        assert self.path == "/api/chat"
        s = self.server
        body = self.rfile.read(int(self.headers["Content-Length"]))
        q = json.loads(body)
        assert q["options"]["num_predict"] == 512 and q["think"] is False
        assert q["model"] == "mock:4b" and q["stream"] is False
        assert b"private-test-marker" not in body and b"127.0.0.1" not in body
        assert "E0308" in q["messages"][0]["content"]
        assert q["options"]["num_ctx"] >= 4096
        s.sent.append(sha(body))
        if s.case == "disconnect":
            return
        if s.writer:
            text = dict(files=[dict(path="out.txt", content="correct")])
        else:
            text = dict(
                tasks=[
                    dict(
                        taskId="one",
                        role="writer",
                        ownedFiles=["out.txt"],
                        prompt="Follow the input.",
                    )
                ],
                maxRetries=0,
            )
            if s.case == "drift":
                s.other.digest = "0" * 64
            if s.case == "mid-file":
                s.inventory.write_text("{}")
        data = dict(
            model="mock:4b",
            node="forged",
            done=True,
            done_reason="stop",
            message=dict(role="assistant", content=json.dumps(text)),
            prompt_eval_count=49,
            eval_count=16,
        )
        if s.case == "wrong":
            data["model"] = "replacement"
        if s.case == "missing":
            del data["eval_count"]
        if s.case == "incomplete":
            data["done"] = False
        if s.case == "remote-reply":
            data["remote_model"] = "remote"
        self.send_json(data)


def case(kind, counts):
    with (
        tempfile.TemporaryDirectory(dir="target", ignore_cleanup_errors=True) as tmp,
        ThreadingHTTPServer(("127.0.0.1", 0), Mock) as a,
        ThreadingHTTPServer(("127.0.0.1", 0), Mock) as b,
    ):
        root = Path(tmp).resolve()
        repo, env, args = fixture(root, "mock:4b", "E0308:\nexpected u8", "Fix out.txt")
        inv = root / "routes.json"
        rows = []
        for i, s in enumerate([a, b]):
            s.sent, s.case, s.digest, s.inventory, s.writer = (
                [],
                kind,
                sha(str(i).encode()),
                inv,
                False,
            )
            rows.append(
                dict(
                    node=f"n{i}",
                    address=f"127.0.0.1:{s.server_port}",
                    model="mock:4b",
                    digest=s.digest,
                )
            )
            threading.Thread(target=s.serve_forever, args=(0.01,), daemon=True).start()
        try:
            catalog = dict(
                version=1, mode="loopback-test", tier="free_pool", nodes=rows
            )
            if kind == "paid":
                catalog["tier"] = "paid"
            if kind == "duplicate":
                rows[1]["address"] = rows[0]["address"]
            if kind == "public":
                rows[0]["address"] = "203.0.113.22:11434"
                catalog["mode"] = "lan"
            if kind == "cloud":
                rows[1]["model"] = "example:cloud"
            inv.write_text(json.dumps(catalog))
            if kind in ("paid", "duplicate", "public", "cloud"):
                invoke(repo, env, inv, "axon_status", {}, True)
                return
            p = invoke(repo, env, inv, "axon_status", preview(args))
            assert "127.0.0.1" not in str(p)
            if kind == "remote":
                assert p["result"]["isError"]
                return
            assert (
                not p["placementVerified"]
                and p["fallback"] is False
                and len(p["freeRoutes"]) == 2
            ), p
            planner, writer = (
                (a, b) if p["placement"]["planner"]["node"] == "n0" else (b, a)
            )
            writer.writer = True
            planner.other = writer
            pin = args["frozenContext"]
            if kind != "no-hash":
                pin["placementSha256"] = p["placementSha256"]
            if kind == "swap":
                rows.reverse()
                inv.write_text(json.dumps(catalog))
            if kind == "other-phase":
                pin["phaseId"] = str(uuid.uuid4())
            if kind == "unbound":
                del args["frozenContext"]
            if kind == "offline":
                writer.shutdown()
                writer.server_close()
            if kind == "bad-tags":
                writer.digest = "0" * 64
            r = invoke(repo, env, inv, "axon_phase", args)
            assert counts == (len(planner.sent), len(writer.sent)), r
            assert "127.0.0.1" not in str(r) and "forged" not in str(r)
            if counts == (0, 0):
                assert r["result"]["isError"]
            elif kind == "ok":
                assert (
                    r["status"] == "completed"
                    and r["placementVerified"]
                    and r["totalTokensUsed"] == 130
                ), r
                for role, s in [("planner", planner), ("writer", writer)]:
                    assert (
                        r[role]["plannedNode"]
                        == r[role]["observedPeerNode"]
                        == p["placement"][role]["node"]
                    )
                    assert r[role]["requestSha256"] == s.sent[0]
                tree = Path(r["tasks"][0]["receipt"]["worktreePath"])
                assert (tree / "out.txt").read_text() == "correct"
                for s in [a, b]:
                    s.shutdown()
                    s.server_close()
                pin["resumeReceiptSha256"] = r["receiptSha256"]
                saved = invoke(repo, env, inv, "axon_phase", args)
                assert saved["replayed"] and saved["newTokensUsed"] == 0
            else:
                assert (
                    r["status"] != "completed"
                    and not r["placementVerified"]
                    and r["tasks"] == []
                ), r
                if kind in ("missing", "wrong", "remote-reply", "disconnect"):
                    assert (
                        r["planner"]["requestWritten"]
                        and r["planner"]["observedPeerNode"]
                        == p["placement"]["planner"]["node"]
                    )
                    assert r["reservationHeld"]
                if kind == "ps":
                    assert r["totalTokensUsed"] == 130 and r["usageComplete"]
            assert (repo / "out.txt").read_text() == "original"
        finally:
            a.shutdown()
            b.shutdown()
            assert len(a.sent) + len(b.sent) == sum(counts)
            print(kind, counts, flush=True)


if __name__ == "__main__":
    for kinds, counts in [
        (
            "paid duplicate public cloud remote no-hash swap other-phase unbound offline bad-tags",
            (0, 0),
        ),
        ("wrong remote-reply drift mid-file incomplete missing disconnect", (1, 0)),
        ("ps ok", (1, 1)),
    ]:
        for kind in kinds.split():
            case(kind, counts)
