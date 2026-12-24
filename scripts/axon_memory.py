"""Axon 迭代流水。每次追加一条事件，并把完整历史写回同目录的看板。"""
import argparse
import hashlib
import subprocess
from contextlib import contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
import re
import secrets
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parent if Path(__file__).name == "axon_memory.py" else None
DEFAULT = Path.home() / "Desktop" / "AXON" / "Axon-rs" if PROJECT else HERE
ROOT = Path(os.environ.get("AXON_MEMORY_DIR", DEFAULT)).resolve()
PAGE = ROOT / "Axon-Rust.html"
ARCHIVE = ROOT / "Axon-Iterations"
LOG = ARCHIVE / "events.jsonl"
TAG = b'<script type="application/json" id="axonIterations">'
END = b"</script>"
STATES = ("进行中", "已完成", "待验证", "受阻", "失败", "已回滚", "已暂停", "待补录", "已关联")
FIELDS = {"id", "time", "title", "area", "status", "change", "check", "next", "ref"}


@contextmanager
def exclusive():
    if any(linked(p) for p in (PAGE, ARCHIVE, LOG, ARCHIVE / ".write.lock")):
        raise ValueError("请使用非链接的看板与归档路径")
    ARCHIVE.mkdir(exist_ok=True)
    with (ARCHIVE / ".write.lock").open("a+b") as handle:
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


def checked(events):
    if not isinstance(events, list):
        raise ValueError("迭代记录应为数组")
    for index, event in enumerate(events, 1):
        if (not isinstance(event, dict) or not FIELDS <= set(event) <= FIELDS | {"actor", "key", "stamp"} or
                not all(isinstance(s, str) for s in event.values()) or
                not event["title"].strip() or not event["change"].strip() or
                not event["id"] or event["status"] not in STATES):
            raise ValueError(f"第 {index} 条事件格式异常，已保留原始记录")
        datetime.fromisoformat(event["time"])
    return events


def decode(page):
    if page.count(TAG) != 1:
        raise ValueError("看板缺少唯一的迭代数据区，已停止更新")
    left, data = page.split(TAG, 1)
    raw, marker, right = data.partition(END)
    if not marker:
        raise ValueError("迭代数据区不完整")
    return left + TAG, checked(json.loads(raw)), marker + right


def disk_events():
    if not LOG.is_file():
        return []
    return checked([json.loads(x) for x in LOG.read_bytes().splitlines() if x.strip()])


def append(events):
    if not events:
        return
    with LOG.open("a+b") as f:
        if f.tell():
            f.seek(-1, os.SEEK_END)
            if f.read(1) != bytes([10]):
                f.write(bytes([10]))
        for event in events:
            f.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf8") + bytes([10]))
        f.flush()
        os.fsync(f.fileno())


def publish(events):
    payload = json.dumps(events, ensure_ascii=False, separators=(",", ":"))
    payload = payload.replace("<", chr(92) + "u" + "003c").encode("utf8")
    for attempt in range(5):
        page = PAGE.read_bytes()
        left, prior, right = decode(page)
        if prior == events:
            return
        if prior != events[:len(prior)]:
            raise ValueError("页面与流水的历史分叉，请先核对两份记录")
        with tempfile.NamedTemporaryFile(dir=ROOT, prefix=".axon-page-", delete=False) as f:
            temp = Path(f.name)
            f.write(left + payload + right)
            f.flush()
            os.fsync(f.fileno())
        try:
            if PAGE.read_bytes() != page:
                continue
            try:
                os.replace(temp, PAGE)
                return
            except PermissionError:
                time.sleep(.12 * (attempt + 1))
        finally:
            temp.unlink(missing_ok=True)
    raise OSError("看板正在被其他进程修改。流水已写入，稍后执行 sync 即可")


def field(value, limit=1000):
    text = (value or "").strip()
    if len(text) > limit:
        raise ValueError(f"单个字段不应超过 {limit} 字")
    if re.search(r"(?i)(?:bearer +[a-z0-9_./+-]{12,}|(?:sk-|ghp_|github_pat_)[a-z0-9_-]{16,}|(?:password|api[_-]?key|access[_-]?token|secret) *[=:：] *[^ ]+)", text):
        raise ValueError("疑似凭据，请仅保留脱敏摘要")
    return text


def make_event(args, events):
    now = datetime.now().astimezone()
    if args.cmd == "log":
        old = next((e for e in reversed(events) if e["id"] == args.id), None)
        if old is None:
            raise ValueError("找不到该迭代 ID，请通过 list 核对")
        uid, title, area = args.id, old["title"], old["area"]
    else:
        uid = now.strftime("%Y%m%d-%H%M%S-") + secrets.token_hex(4)
        title, area = field(args.title, 120), field(args.area, 60)
    if not title or not area:
        raise ValueError("标题和模块不能为空")
    event = dict(id=uid, time=now.isoformat(timespec="seconds"), title=title, area=area,
                 status=args.status, change=field(args.change), check=field(args.check),
                 next=field(args.next), ref=field(args.ref, 500))
    event["actor"] = field(getattr(args, "actor", ""), 64) or "未知"
    if args.cmd != "start" and (not event["check"] or not event["next"]):
        raise ValueError("请写明验证情况和下一步，未测时注明原因")
    return checked([event])[0]


# Workspace snapshots are private, replaceable indexes. The journal stays append-only.
def git(repo, *args, optional=False):
    cmd = ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-C", str(repo), *args]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
    if result.returncode and not (optional and result.returncode == 1):
        raise ValueError("Git 查询失败，未推进检查点。请检查仓库和 Git 可用性。")
    return result.stdout.decode("utf-8", errors="replace").rstrip(chr(10))


def allowed(name):
    path = Path(name)
    if (not name or path.is_absolute() or path.drive or ".." in path.parts or len(name) > 240
            or any(ord(c) < 32 for c in name) or chr(92) in name or ":" in name):
        return False
    if any(p.lower() in {".local", ".git", "target", "node_modules", "vendor", "__pycache__", ".ssh", ".aws"}
           for p in path.parts):
        return False
    if re.search(r"(?i)(?:[.]env|secret|credential|password|token|private[_.-]?key|api[_.-]?key|id_rsa|ghp_|sk-)", name):
        return False
    return (path.suffix.lower() in {".rs", ".toml", ".md", ".py", ".ps1", ".sh", ".lean", ".ts", ".tsx", ".js",
                                    ".mjs", ".cjs", ".html", ".css", ".yaml", ".yml", ".cmd", ".bat", ".json",
                                    ".txt", ".proto", ".sql", ".go", ".c", ".h", ".cpp", ".jsx", ".lock"}
            or path.name in {"LICENSE", "Makefile", "Dockerfile", ".gitignore", ".gitattributes"})


def linked(p):
    return p.is_symlink() or getattr(p, "is_junction", lambda: False)()


def regular(root, path):
    probe = path
    while probe != root:
        if linked(probe) or probe.parent == probe:
            return False
        probe = probe.parent
    return path.is_file() and path.resolve().is_relative_to(root)


def workspace(repo):
    top = git(repo, "rev-parse", "--show-toplevel")
    if Path(top).resolve() != repo:
        raise ValueError("请指定 Axon 仓库根目录")
    head = git(repo, "rev-parse", "--verify", "--quiet", "HEAD", optional=True)
    dirty = git(repo, "status", "--porcelain=v1", "-z", "--no-renames", "--untracked-files=all")
    dirty_entries = []
    for line in dirty.split(chr(0)):
        if len(line) <= 3:
            continue
        name = line[3:]
        if allowed(name):
            dirty_entries.append((line[:2], name))
    index = {}
    if dirty_entries:
        ls_args = (
            ("--literal-pathspecs", "ls-files", "--stage", "-z", "--", *(name for _, name in dirty_entries))
            if len(dirty_entries) <= 64
            else ("ls-files", "--stage", "-z")
        )
        for line in git(repo, *ls_args).split(chr(0)):
            meta, _, name = line.partition(chr(9))
            if name:
                index[name] = meta
    files = {}
    for status, name in dirty_entries:
        path = repo / name
        fingerprint = hashlib.sha256((status + index.get(name, "")).encode())
        if regular(repo, path):
            stat = path.stat()
            if stat.st_size <= 4_000_000:
                fingerprint.update(path.read_bytes())
            else:
                fingerprint.update(f"{stat.st_size}:{stat.st_mtime_ns}".encode())
        elif path.exists() or linked(path):
            continue
        files[name] = fingerprint.hexdigest()
    boots = {}
    runs = repo / ".local" / "runs"
    if runs.is_dir() and not linked(runs) and not linked(runs.parent):
        for path in runs.rglob("boot*.log"):
            if not regular(repo, path) or path.stat().st_size > 256000:
                continue
            text = path.read_bytes().decode("utf8", errors="replace")
            for uid in re.findall(r'(?m)^AXON bootstrap "(run_[0-9a-zA-Z_-]{6,90})" rejected [0-9]+ failing test[(]s[)], passed [0-9]+ after merge, replayed [0-9]+ events *\r?$', text):
                boots[uid] = True
    if head != git(repo, "rev-parse", "--verify", "--quiet", "HEAD", optional=True):
        raise ValueError("扫描期间 HEAD 变化，请重新执行 scan")
    return dict(version=1, head=head, files=files, boots=sorted(boots))


def discovered(key, stamp, title, ref):
    boot = key.startswith("run:")
    now = datetime.now().astimezone()
    uid = now.strftime("%Y%m%d-%H%M%S-") + secrets.token_hex(4)
    return dict(id=uid, time=now.isoformat(timespec="seconds"), title=title,
                area="自举日志" if boot else "项目检查", actor="Axon 自举" if boot else "未知",
                key=key, stamp=stamp, ref=ref, status="待验证" if boot else "待补录",
                change="发现新的受控自举摘要。" if boot else "发现尚未关联的变更，执行者和用途待确认。",
                check="只确认日志格式和运行 ID，尚未验证交付。" if boot else "仅检测到 Git 或工作区变化，未判定测试结果。",
                next="核对证据后按本 ID 补录，或在对应迭代中显式关联。")


def checkpoint(path, data):
    if path.is_file() and json.loads(path.read_text(encoding="utf8")) == data:
        return
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf8", dir=path.parent, delete=False) as output:
        json.dump(data, output, ensure_ascii=False, sort_keys=True)
        output.flush()
        os.fsync(output.fileno())
    temp = Path(output.name)
    try:
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def claims(args, repo):
    keys = set()
    for name in getattr(args, "file", []):
        name = Path(name).as_posix()
        if not allowed(name):
            raise ValueError("请使用允许登记的项目相对路径")
        keys.add("file:" + name)
    for sha in getattr(args, "commit", []):
        if not re.fullmatch("[0-9a-fA-F]{7,64}", sha):
            raise ValueError("请提供实际提交号")
        keys.add("git:" + git(repo, "rev-parse", "--verify", sha + "^{commit}"))
    for run in getattr(args, "run", []):
        if not re.fullmatch("run_[a-zA-Z0-9_-]{6,90}", run):
            raise ValueError("运行 ID 格式不正确")
        keys.add("run:" + run)
    return keys


def audit(repo, events, manual, args):
    local = repo / ".local"
    if linked(local):
        raise ValueError("项目本地目录不可使用链接")
    local.mkdir(exist_ok=True)
    path = local / "axon-memory-state.json"
    if linked(path):
        raise ValueError("不能使用链接检查点")
    prev = json.loads(path.read_text(encoding="utf8")) if path.exists() else None
    if prev is not None and (not isinstance(prev, dict) or prev.get("version") != 1 or
                             not isinstance(prev.get("files"), dict) or not isinstance(prev.get("boots"), list) or
                             not re.fullmatch("(?:[0-9a-f]{40}|[0-9a-f]{64})?", str(prev.get("head")))):
        raise ValueError("工作区检查点异常，未覆盖")
    snap = workspace(repo)
    if prev is None:
        print(f"建立项目基线 · 现有 {len(snap['files'])} 个变更文件、{len(snap['boots'])} 份自举摘要，未追溯归属")
        prev = snap
    seen, latest = {}, {}
    for event in events:
        latest[event["id"]] = event
        if event.get("key"):
            seen[event["key"]] = event
    own = claims(args, repo)
    # A matching log ID is sufficient for direct completion of a report.
    if manual and manual["id"] in latest and latest[manual["id"]].get("key"):
        own.add(latest[manual["id"]]["key"])
    if own and manual:
        manual["ref"] = field(" · ".join(filter(None, [manual["ref"], *sorted(own)])), 1000)
    new = []
    def mark(key, stamp, title, ref):
        prior = seen.get(key)
        if key in own or (prior and not key.startswith("file:")):
            return
        opened = prior and latest[prior["id"]]["status"] in ("待补录", "待验证")
        # Coalesce repeated saves until the existing report is resolved.
        if not opened:
            new.append(discovered(key, stamp, title, ref))
    old, head = prev["head"], snap["head"]
    if head != old and head:
        commits = git(repo, "rev-list", "--reverse", head, *(["^" + old] if old else [])).splitlines()
        for sha in commits:
            mark("git:" + sha, sha, "Git 提交 · " + sha[:10], sha)
    for name, digest in snap["files"].items():
        if prev["files"].get(name) != digest:
            mark("file:" + name, digest, "工作区变更 · " + name, name)
    for run in sorted(set(snap["boots"]) - set(prev["boots"])):
        mark("run:" + run, run, "自举回执 · " + run[:16], run)
    if manual:
        for key in sorted(own):
            held = seen.get(key)
            if not held or held["id"] == manual["id"]:
                continue
            pending = latest[held["id"]]
            if pending["status"] not in ("待补录", "待验证"):
                continue
            new.append(dict(pending, time=manual["time"], status="已关联", actor=manual["actor"],
                            change="已由对应迭代显式关联。", check="结果以关联迭代的验收为准。",
                            next="查看关联迭代", ref=manual["id"]))
    return new, path, snap


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", type=Path, default=PROJECT, help="关联的 Axon Git 根目录")
    subs = p.add_subparsers(dest="cmd", required=True)
    for cmd, desc in (("start", "登记目标，返回迭代 ID"), ("log", "按 ID 追加阶段进展或结果"), ("add", "一次性补录已开展的迭代")):
        sub = subs.add_parser(cmd, help=desc)
        sub.add_argument("--actor", help="实际执行者，例如 Neon、Codex、DSH 或本人")
        if cmd == "log":
            sub.add_argument("id", help="start 返回的迭代 ID")
        else:
            sub.add_argument("title", help="简短的迭代标题")
            sub.add_argument("--area", default="Axon", help="模块或工作类型")
        if cmd == "start":
            sub.set_defaults(status="进行中", check="等待验证", change="开始本轮迭代")
        else:
            sub.add_argument("--status", choices=STATES[:-2], required=True)
            sub.add_argument("--file", action="append", default=[], help="确认本轮修改的相对路径，可重复")
            sub.add_argument("--commit", action="append", default=[], help="确认本轮提交，可重复")
            sub.add_argument("--run", action="append", default=[], help="已核对的自举运行 ID，可重复")
            sub.add_argument("--change", required=True, help="实际变化或受阻原因")
            sub.add_argument("--check", required=True, help="实测结果或未测原因")
        sub.add_argument("--next", required=cmd != "start", default="跟进实现和验证", help="下一步或已收尾")
        sub.add_argument("--ref", default="", help="可选的提交、运行 ID 或证据相对路径")
    subs.add_parser("list", help="查看最近迭代及尚未收尾的任务")
    subs.add_parser("sync", help="修复缺少尾部事件的看板或流水")
    subs.add_parser("verify", help="逐条核对看板和磁盘流水")
    subs.add_parser("scan", help="扫描未关联的变更和自举回执")
    subs.add_parser("pending", help="列出所有待补录和待验证条目")
    args = p.parse_args()
    if not PAGE.is_file():
        raise ValueError("未找到共享看板，请将 AXON_MEMORY_DIR 指向原看板目录，勿另建历史")
    if not args.repo and (args.cmd == "scan" or any(getattr(args, k, None) for k in ("file", "commit", "run"))):
        raise ValueError("请从项目运行 scripts/axon_memory.py，或在子命令前指定 --repo")
    with exclusive():
        page_events = decode(PAGE.read_bytes())[1]
        journal = disk_events()
        common = min(len(page_events), len(journal))
        if page_events[:common] != journal[:common]:
            raise ValueError("检测到两份历史不一致，请保留原件并核对差异")
        events = max((journal, page_events), key=len)
        manual = make_event(args, events) if args.cmd in ("start", "add", "log") else None
        path, snap = None, None
        if args.repo and args.cmd not in ("sync", "verify"):
            found, path, snap = audit(args.repo.resolve(), events, manual, args)
            events = events + found
            if found:
                print(f"项目检查新增 {len(found)} 条记录")
        if manual:
            events = events + [manual]
        if args.cmd != "verify":
            checked(events)
            append(events[len(journal):])
            publish(events)
        if events != disk_events() or events != decode(PAGE.read_bytes())[1]:
            raise ValueError("流水和 HTML 未完全同步，请执行 sync")
        if path:
            checkpoint(path, snap)
        if manual:
            print("ID", manual["id"])
        if args.cmd in ("list", "pending"):
            latest = {}
            for e in reversed(events):
                latest.setdefault(e["id"], e)
            for i, e in enumerate(latest.values()):
                pending = e["status"] in ("待补录", "待验证")
                if pending or (args.cmd == "list" and (i < 20 or e["status"] in ("进行中", "已暂停", "受阻"))):
                    print(e["id"], e["status"], e.get("actor", "未知"), e["title"], e["next"])
        print(f"OK  {len(set(e['id'] for e in events))} 次迭代 / {len(events)} 条记录 · HTML 与流水一致")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
