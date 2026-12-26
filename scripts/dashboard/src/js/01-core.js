/* 01-core.js — Shared utilities, routing, state, live sync & global delegation */

const $ = id => document.getElementById(String(id || "").replace(/^#/, ""));
const APP = JSON.parse($("axonAppData").textContent);
const embeddedIterations = JSON.parse($("axonIterations").textContent);

const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  "\"": "&quot;",
  "'": "&#39;"
}[c]));

const put = (id, v) => {
  const el = $(id);
  if (el) el.textContent = v ?? "";
};

const fmtCode = s => esc(s).replace(/`([^`]+)`/g, "<code>$1</code>");

const fmtDate = v => {
  if (!v) return "—";
  const d = new Date(v);
  return isNaN(d) ? String(v) : d.toLocaleDateString("zh-CN", {
    year: "numeric",
    month: "2-digit",
    day: "2-digit"
  });
};

const fmtStamp = v => {
  if (!v) return "—";
  const d = new Date(v);
  return isNaN(d) ? String(v) : d.toLocaleString("zh-CN", {
    hour12: false,
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit"
  });
};

const fmtNum = n => {
  const num = Number(n);
  return Number.isFinite(num) ? num.toLocaleString("en-US") : String(n ?? "—");
};

const fmtRelTime = v => {
  if (!v) return "—";
  const ts = typeof v === "number" ? v : Date.parse(v);
  if (!Number.isFinite(ts) || ts <= 0) return "—";
  const diff = Math.max(0, Math.floor((Date.now() - ts) / 1000));
  if (diff < 60) return "刚刚";
  if (diff < 3600) return `${Math.floor(diff / 60)}分钟前`;
  if (diff < 86400) return `${Math.floor(diff / 3600)}小时前`;
  return fmtStamp(ts);
};

let _toastTimer = null;
function toast(msg) {
  const el = $("toast");
  if (!el) return;
  el.textContent = String(msg ?? "");
  el.hidden = false;
  el.classList.add("show");
  el.classList.remove("hidden");
  if (_toastTimer) clearTimeout(_toastTimer);
  _toastTimer = setTimeout(() => {
    el.classList.remove("show");
    el.classList.add("hidden");
    el.hidden = true;
    _toastTimer = null;
  }, 2600);
}

function openModal(title, html) {
  const dlg = $("modal");
  if (!dlg) return;
  const titleEl = $("modalTitle") || dlg.querySelector(".modal-title, h2, h3");
  const bodyEl = $("modalBody") || dlg.querySelector(".modal-body");
  if (titleEl) titleEl.textContent = title ?? "";
  if (bodyEl) bodyEl.innerHTML = html ?? "";
  if (typeof dlg.showModal === "function") {
    if (!dlg.open) dlg.showModal();
  } else {
    dlg.setAttribute("open", "");
  }
}

function closeModal() {
  const dlg = $("modal");
  if (!dlg) return;
  if (typeof dlg.close === "function" && dlg.open) {
    dlg.close();
  } else {
    dlg.removeAttribute("open");
  }
}

async function copyText(str) {
  const text = String(str ?? "");
  try {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(text);
      toast("已复制到剪贴板");
      return true;
    }
  } catch (_) {
    // Fall through to manual copy modal
  }
  openModal(
    "手动复制内容",
    `<p class="muted" style="margin:0 0 10px">当前环境无法直接写入剪贴板，请全选下方内容复制：</p>` +
    `<textarea class="copy-fallback" readonly rows="10" style="width:100%;font-family:var(--mono,monospace);font-size:12px;padding:10px;border-radius:8px;box-sizing:border-box;">${esc(text)}</textarea>`
  );
  const dlg = $("modal");
  const ta = dlg && dlg.querySelector("textarea.copy-fallback");
  if (ta) {
    ta.focus();
    ta.select();
  }
  return false;
}

const TABS = ["overview", "architecture", "quality", "soma", "journal", "archive"];

const LEGACY_HASH_MAP = {
  home: ["overview", "all"],
  all: ["overview", "all"],
  tracks: ["overview", "all"],
  engine: ["overview", "engine"],
  client: ["overview", "client"],
  site: ["overview", "site"],
  currentArch: ["architecture", "layers"],
  health: ["quality", "overview"],
  abilities: ["quality", "abilities"],
  iterations: ["journal", "iterations"],
  ideas: ["journal", "ideas"],
  rounds: ["archive", "rounds"],
  versions: ["archive", "versions"],
  records: ["archive", "records"],
  soma: ["soma", "peers"],
  somaPeers: ["soma", "peers"],
  harness: ["soma", "peers"]
};

const _tabRegistry = Object.create(null);

const state = {
  syncMode: "snapshot",
  server: location.protocol.startsWith("http") &&
    !/^127\.0\.0\.1:18765$/.test(location.host) &&
    /^\/[A-Za-z0-9_-]{16,}\/$/.test(location.pathname),
  iterations: embeddedIterations.slice(),
  live: (() => {
    const _seed = (APP.archive && APP.archive.seed) ? APP.archive.seed : {};
    const _meta = APP.meta || {};
    const _tracks = (APP.tracks && APP.tracks.items) ? APP.tracks.items : {};
    return {
      ..._seed,
      head: _meta.commit || _seed.head || "—",
      version: _meta.version || _seed.version || "—",
      git: Array.isArray(_meta.git) && _meta.git.length ? _meta.git : (_seed.git || []),
      rs: _meta.rustFiles ?? _seed.rs,
      services: {},
      tracks: {
        engine: _tracks.engine ? { ..._tracks.engine } : null,
        client: _tracks.client ? { ..._tracks.client } : null,
        site: _tracks.site ? { ..._tracks.site } : null
      }
    };
  })(),
  abilityRuns: [],
  memoryScan: "",
  dirHandle: null,
  route: { tab: "overview", sub: "" },
  lastSyncAt: null
};

function registerTab(name, api) {
  if (!name || !api) return;
  _tabRegistry[name] = (typeof api === "function") ? { render: api, onLive: null, onShow: null } : api;
}

function parseRoute(rawHash) {
  let clean = String(rawHash ?? location.hash ?? "").replace(/^#\/?/, "").trim();
  try {
    clean = decodeURIComponent(clean);
  } catch (_) {
    // keep raw string
  }
  if (!clean) return ["overview", ""];

  if (Object.prototype.hasOwnProperty.call(LEGACY_HASH_MAP, clean)) {
    return LEGACY_HASH_MAP[clean].slice();
  }

  if (/^milestone-[0-9a-fA-F]+$/i.test(clean)) {
    window._pendingMilestone = clean;
    return ["archive", "versions"];
  }

  const slashIdx = clean.indexOf("/");
  const tabPart = slashIdx >= 0 ? clean.slice(0, slashIdx) : clean;
  const subPart = slashIdx >= 0 ? clean.slice(slashIdx + 1) : "";

  if (TABS.includes(tabPart)) {
    return [tabPart, subPart];
  }

  if (Object.prototype.hasOwnProperty.call(LEGACY_HASH_MAP, tabPart)) {
    const mapped = LEGACY_HASH_MAP[tabPart];
    return [mapped[0], subPart || mapped[1]];
  }

  return ["overview", ""];
}

function applyRoute() {
  const [tab, sub] = parseRoute(location.hash);
  const prevTab = state.route.tab;
  state.route = { tab, sub };

  document.querySelectorAll(".nav-tabs button[data-nav]").forEach(btn => {
    const active = btn.dataset.nav === tab;
    if (active) {
      btn.setAttribute("aria-current", "true");
    } else {
      btn.removeAttribute("aria-current");
    }
    btn.classList.toggle("active", active);
  });

  for (const name of TABS) {
    const panel = $(`tab-${name}`);
    if (panel) { const hide = (name !== tab); panel.hidden = hide; panel.classList.toggle("hidden", hide); }
  }

  const api = _tabRegistry[tab];
  if (api && typeof api.render === "function") {
    api.render(sub);
  }
  if (api && typeof api.onShow === "function") {
    api.onShow(sub);
  }

  if (prevTab !== tab && typeof window.scrollTo === "function") {
    window.scrollTo({ top: 0, behavior: "instant" });
  }
}

function navigate(tab, sub = "") {
  const targetTab = TABS.includes(tab) ? tab : "overview";
  const targetSub = sub ? String(sub) : "";
  const nextHash = `#${targetTab}${targetSub ? "/" + targetSub : ""}`;
  if (location.hash !== nextHash) {
    location.hash = nextHash;
  } else {
    applyRoute();
  }
}

function uniqueLatestIterations(list) {
  const items = Array.isArray(list) ? list : [];
  const byId = new Map();
  for (let i = 0; i < items.length; i++) {
    const ev = items[i];
    if (!ev || !ev.id) continue;
    const prev = byId.get(ev.id);
    if (!prev) {
      byId.set(ev.id, ev);
      continue;
    }
    const prevTime = Date.parse(prev.time || 0) || 0;
    const curTime = Date.parse(ev.time || 0) || 0;
    if (curTime >= prevTime) {
      byId.set(ev.id, ev);
    }
  }
  return Array.from(byId.values()).sort((a, b) => {
    const ta = Date.parse(a.time || 0) || 0;
    const tb = Date.parse(b.time || 0) || 0;
    return tb - ta;
  });
}

function handoffText() {
  const meta = APP.meta || {};
  const health = APP.health || {};
  const latest = uniqueLatestIterations(state.iterations)[0] || null;
  const head = state.live.head || meta.commit || "unknown";
  const branch = state.live.branch || meta.branch || "main";
  const describe = meta.describe || "";
  const tracks = state.live.tracks || {};
  const tSum = ["engine", "client", "site"].map(k => {
    const t = tracks[k];
    if (!t) return null;
    const tag = t.ahead ? ` +${t.ahead}未推` : "";
    const dirty = t.dirty != null ? ` · ${t.dirty}改` : "";
    return `- **${t.shortName || k}** (\`${t.repoName || k}\`): \`${t.branch || "main"}\` @ \`${t.head || "—"}\`${tag}${dirty}`;
  }).filter(Boolean);
  const lines = [
    `# Axon 三线并行续开发交接`,
    ``,
    ...tSum,
    `- **引擎健康**: ${health.overallScore ?? "—"} / ${health.grade ?? "—"} — ${health.verdict || ""}`,
    `- **同步状态**: ${state.syncMode} (${fmtStamp(state.lastSyncAt || meta.builtAt || meta.evaluatedAt || meta.generatedAt || meta.updatedAt)})`
  ];

  if (latest) {
    lines.push(
      ``,
      `## 最近迭代`,
      `- **ID**: \`${latest.id}\` · **状态**: ${latest.status || "—"} · **执行者**: ${latest.actor || "未知"} · **模块**: ${latest.area || "Axon"}`,
      `- **目标**: ${latest.title || "—"}`,
      `- **变更**: ${latest.change || "—"}`,
      `- **验证**: ${latest.check || "—"}`,
      `- **下一步**: ${latest.next || "—"}`
    );
  }

  const actions = Array.isArray(health.actions) ? health.actions.slice(0, 4) : [];
  if (actions.length) {
    lines.push(``, `## 优先收敛项`);
    for (const act of actions) {
      const pTag = act.prio || act.priority || "";
      const prio = pTag ? `[${pTag}] ` : "";
      const title = act.title || act.name || act.detail || "";
      const cmd = act.cmd || act.command ? ` → \`${act.cmd || act.command}\`` : "";
      lines.push(`- ${prio}${title}${cmd}`);
    }
  }

  lines.push(
    ``,
    `## 启动核对命令`,
    "```bash",
    "python -I -X utf8 scripts/axon_memory.py list",
    "python -I -B -X utf8 scripts/check_code_health.py",
    "cargo test --workspace",
    "```"
  );
  return lines.join("\n");
}

function saveMarkdownExport() {
  const iso = new Date().toISOString().slice(0, 10);
  const filename = `Axon-交接-${iso}.md`;
  const blob = new Blob([handoffText() + "\n"], { type: "text/markdown;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
  toast(`已导出 ${filename}`);
}

/* --- IndexedDB + File System Access API --- */

const IDB_NAME = "axon-rs-progress-local-v1";
const IDB_STORE = "handles";

function openHandleDB() {
  return new Promise((resolve, reject) => {
    if (typeof indexedDB === "undefined") {
      reject(new Error("IndexedDB unavailable"));
      return;
    }
    const req = indexedDB.open(IDB_NAME, 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains(IDB_STORE)) {
        db.createObjectStore(IDB_STORE);
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error || new Error("IndexedDB open failed"));
  });
}

async function saveDirHandle(handle) {
  const db = await openHandleDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(IDB_STORE, "readwrite");
    tx.objectStore(IDB_STORE).put(handle, "repo");
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
  });
}

async function loadDirHandle() {
  const db = await openHandleDB();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(IDB_STORE, "readonly");
    const req = tx.objectStore(IDB_STORE).get("repo");
    req.onsuccess = () => resolve(req.result || null);
    req.onerror = () => reject(req.error);
  });
}

async function readTextAtPath(rootHandle, parts) {
  try {
    let dir = rootHandle;
    for (let i = 0; i < parts.length - 1; i++) {
      dir = await dir.getDirectoryHandle(parts[i]);
    }
    const fh = await dir.getFileHandle(parts[parts.length - 1]);
    const file = await fh.getFile();
    return await file.text();
  } catch (_) {
    return "";
  }
}

async function collectRustFiles(rootHandle) {
  const files = [];
  async function walk(dirHandle, prefix) {
    for await (const [name, entry] of dirHandle.entries()) {
      if (name === "target" || name === ".git" || name === "node_modules") continue;
      const rel = prefix ? `${prefix}/${name}` : name;
      if (entry.kind === "directory") {
        await walk(entry, rel);
      } else if (entry.kind === "file" && name.endsWith(".rs")) {
        try {
          const f = await entry.getFile();
          files.push({
            path: rel,
            size: f.size,
            modified: new Date(f.lastModified).toISOString()
          });
        } catch (_) {
          files.push({ path: rel, size: 0, modified: "" });
        }
      }
    }
  }
  try {
    const cratesDir = await rootHandle.getDirectoryHandle("crates");
    await walk(cratesDir, "crates");
  } catch (_) {
    // crates/ not found
  }
  files.sort((a, b) => (Date.parse(b.modified || 0) || 0) - (Date.parse(a.modified || 0) || 0));
  return files;
}

async function collectLocalRuns(rootHandle) {
  const runs = [];
  try {
    const localDir = await rootHandle.getDirectoryHandle(".local");
    const runsDir = await localDir.getDirectoryHandle("runs");
    for await (const [name, entry] of runsDir.entries()) {
      if (entry.kind === "file") {
        try {
          const f = await entry.getFile();
          runs.push({
            name,
            size: f.size,
            modified: new Date(f.lastModified).toISOString()
          });
        } catch (_) {
          runs.push({ name, size: 0, modified: "" });
        }
      } else if (entry.kind === "directory") {
        runs.push({ name, kind: "directory", modified: "" });
      }
    }
  } catch (_) {
    // .local/runs/ optional
  }
  runs.sort((a, b) => (Date.parse(b.modified || 0) || 0) - (Date.parse(a.modified || 0) || 0));
  return runs;
}

async function readGitHeadFromDir(repoHandle) {
  const headText = (await readTextAtPath(repoHandle, [".git", "HEAD"])).trim();
  let branch = "", head = "";
  if (headText.startsWith("ref:")) {
    const refPath = headText.slice(4).trim();
    branch = refPath.replace(/^refs\/heads\//, "");
    const sha = (await readTextAtPath(repoHandle, [".git", ...refPath.split("/")])).trim();
    head = sha.slice(0, 7);
  } else if (/^[0-9a-f]{7,}/i.test(headText)) {
    branch = "HEAD";
    head = headText.slice(0, 7);
  }
  const git = [];
  const logText = await readTextAtPath(repoHandle, [".git", "logs", "HEAD"]);
  if (logText) {
    const lines = logText.trim().split(/\r?\n/).slice(-10).reverse();
    for (const ln of lines) {
      const m = ln.match(/^[0-9a-f]+\s+([0-9a-f]+)\s+.+?\s+(\d+)\s+[+-]\d{4}\t(.+)$/);
      if (m) git.push([m[1].slice(0, 7), Number(m[2]) * 1000, m[3].replace(/^(?:commit|merge|rebase)[^:]*:\s*/i, "").slice(0, 140)]);
    }
  }
  return { branch, head, git, latestCommitTime: git[0] ? git[0][1] : 0 };
}

function mergeTrackLive(kind, patch) {
  if (!patch || typeof patch !== "object") return;
  const cur = (state.live.tracks && state.live.tracks[kind]) || ((APP.tracks && APP.tracks.items && APP.tracks.items[kind]) || {});
  const merged = { ...cur, ...patch };
  if (cur.metrics || patch.metrics) merged.metrics = { ...(cur.metrics || {}), ...(patch.metrics || {}) };
  state.live.tracks = state.live.tracks || {};
  state.live.tracks[kind] = merged;
}

async function readSiteSnapshotFromDir(siteHandle) {
  const parseJ = async parts => { try { return JSON.parse(await readTextAtPath(siteHandle, parts)); } catch (_) { return null; } };
  const [cfg, lb, rel, gi] = await Promise.all([
    parseJ(["public", "data", "site_config.json"]),
    parseJ(["public", "data", "leaderboard.v1.json"]),
    parseJ(["public", "data", "releases.json"]),
    readGitHeadFromDir(siteHandle)
  ]);
  const patch = { online: true, ...gi };
  const metrics = {};
  if (cfg) { metrics.version = cfg.version || ""; metrics.siteUrl = cfg.site_url || ""; }
  if (lb) {
    const cr = lb.commit_reveal || {};
    metrics.leaderboard = {
      tier: lb.execution_tier || "UNKNOWN",
      isRealVerified: !!lb.is_real_verified,
      somaSha: String(lb.soma_git_sha || "").slice(0, 10),
      generatedAt: lb.generated_at_utc || "",
      totalTasks: cr.total_tasks || 0,
      splits: cr.splits || {},
      suiteSha: String(cr.suite_sha256 || "").slice(0, 12),
      overfitAlert: !!cr.overfitting_alert,
      trajectories: Array.isArray(lb.trajectory_index) ? lb.trajectory_index.length : 0,
      historyCount: Array.isArray(lb.history) ? lb.history.length : 0,
      entries: (lb.entries || []).slice(0, 6).map(e => ({ name: e.display_name || e.runner || "", runner: e.runner || "", model: e.model_id || "", passed: e.summary?.passed_tasks || 0, total: e.summary?.total_tasks || 0, passAt1: e.summary?.pass_at_1, cacheHitPct: e.summary?.cache_hit_rate_pct, p50Ms: e.summary?.p50_ms }))
    };
  }
  if (rel) {
    metrics.releases = { status: rel.status || "source_only", latestTag: rel.latest_tag || null, somaSha: String(rel.soma_git_sha || "").slice(0, 10), mirror: rel.mirror_name || "", platforms: (rel.platforms || []).slice(0, 8).map(p => [p.id || "", p.label || p.id || "", !!p.available, p.artifact_name || ""]) };
  }
  if (Object.keys(metrics).length) patch.metrics = metrics;
  mergeTrackLive("site", patch);
}

async function readLocalRepo(handle) {
  const tryDir = async name => { try { return await handle.getDirectoryHandle(name); } catch (_) { return null; } };
  const [subEngine, subClient, subSite] = await Promise.all([tryDir("axon-rs"), tryDir("axon-soma"), tryDir("axon-soma-site")]);
  const isParent = !!(subEngine || subClient || subSite);
  const engineDir = subEngine || (handle.name === "axon-rs" || (!isParent && !handle.name.includes("soma")) ? handle : null);
  const clientDir = subClient || (handle.name === "axon-soma" ? handle : null);
  const siteDir = subSite || (handle.name === "axon-soma-site" ? handle : null);

  if (engineDir) {
    const [cargoToml, progressMd, morningMd, finalQaMd, rustFiles, localRuns, gi] = await Promise.all([
      readTextAtPath(engineDir, ["Cargo.toml"]),
      readTextAtPath(engineDir, [".local", "progress.md"]),
      readTextAtPath(engineDir, [".local", "MORNING.md"]),
      readTextAtPath(engineDir, [".local", "FINAL-QA.md"]),
      collectRustFiles(engineDir),
      collectLocalRuns(engineDir),
      readGitHeadFromDir(engineDir)
    ]);
    const verMatch = cargoToml.match(/^\s*version\s*=\s*"([^"]+)"/m);
    state.live = {
      ...state.live,
      connected: true,
      repoName: engineDir.name || "axon-rs",
      cargoToml,
      version: verMatch ? verMatch[1] : (state.live.version || ""),
      progressMd, morningMd, finalQaMd,
      files: rustFiles.length ? rustFiles : (state.live.files || []),
      rustFileCount: rustFiles.length || state.live.rustFileCount || 0,
      localRuns,
      updatedAt: new Date().toISOString()
    };
    mergeTrackLive("engine", { online: true, ...gi, files: rustFiles.slice(0, 8).map(f => [f.path, Date.parse(f.modified || 0) || 0]), metrics: { version: verMatch ? verMatch[1] : undefined, rsFiles: rustFiles.length || undefined } });
  }
  if (clientDir) {
    const [cargoToml, gi, rustFiles] = await Promise.all([readTextAtPath(clientDir, ["Cargo.toml"]), readGitHeadFromDir(clientDir), collectRustFiles(clientDir)]);
    const verMatch = cargoToml.match(/^\s*version\s*=\s*"([^"]+)"/m);
    mergeTrackLive("client", { online: true, ...gi, files: rustFiles.slice(0, 8).map(f => [f.path, Date.parse(f.modified || 0) || 0]), metrics: { version: verMatch ? verMatch[1] : undefined, rsFiles: rustFiles.length || undefined } });
  }
  if (siteDir) {
    await readSiteSnapshotFromDir(siteDir);
  }
  state.syncMode = "live";
  state.lastSyncAt = Date.now();
}

async function connectRepo() {
  if (typeof window.showDirectoryPicker !== "function") {
    openModal(
      "浏览器不支持本地目录连接",
      `<p>当前浏览器未提供 File System Access API（<code>showDirectoryPicker</code>）。</p>` +
      `<p class="muted">请使用桌面版 Chrome / Edge 打开，或运行 <code>Axon-Live.cmd</code> 开启实时同步服务。</p>`
    );
    return;
  }
  try {
    const handle = await window.showDirectoryPicker({ id: "axon-rs-repo", mode: "read" });
    state.dirHandle = handle;
    try {
      await saveDirHandle(handle);
    } catch (_) {
      // ignore IDB persistence errors in private browsing
    }
    await readLocalRepo(handle);
    updateSyncPill();
    notifyTabsLive();
    toast(`已连接本地仓库：${handle.name}`);
  } catch (err) {
    if (err && err.name === "AbortError") return;
    toast(`连接本地仓库失败：${err && err.message ? err.message : "未知错误"}`);
  }
}

async function restoreRepoHandle() {
  if (typeof window.showDirectoryPicker !== "function") return;
  try {
    const handle = await loadDirHandle();
    if (!handle || typeof handle.queryPermission !== "function") return;
    const perm = await handle.queryPermission({ mode: "read" });
    if (perm !== "granted") return;
    state.dirHandle = handle;
    await readLocalRepo(handle);
    updateSyncPill();
    notifyTabsLive();
  } catch (_) {
    // stay silently in snapshot mode
  }
}

function updateSyncPill() {
  const pill = $("syncPill");
  if (!pill) return;
  const textEl = $("syncText");
  const setLabel = txt => { if (textEl) textEl.textContent = txt; else pill.textContent = txt; };
  pill.classList.remove("live", "snapshot", "stale");
  pill.classList.add(state.syncMode || "snapshot");

  if (state.syncMode === "live") {
    const t = state.lastSyncAt ? new Date(state.lastSyncAt).toLocaleTimeString("zh-CN", { hour12: false }) : "";
    setLabel(state.server ? `实时同步${t ? " · " + t : ""}` : "本地已连接");
    pill.title = state.lastSyncAt ? `最近同步：${fmtStamp(state.lastSyncAt)}` : "实时同步中";
  } else if (state.syncMode === "stale") {
    setLabel("同步暂停");
    pill.title = "无法连接到本地实时服务，保留最近一次状态";
  } else {
    setLabel("离线快照");
    pill.title = "静态快照模式（可连接本地父目录 D:\\DSH program 或通过 Axon-Live.cmd 开启三仓实时同步）";
  }
}

function notifyTabsLive() {
  for (const name of TABS) {
    const api = _tabRegistry[name];
    if (api && typeof api.onLive === "function") {
      try {
        api.onLive(state);
      } catch (_) {
        // isolate tab live handler errors
      }
    }
  }
}

async function refreshLive(force = false) {
  if (state.server) {
    try {
      const res = await fetch(location.pathname + "state", { cache: "no-store" });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const data = await res.json();
      if (data && typeof data === "object") {
        if (Array.isArray(data.iterations)) {
          state.iterations = data.iterations;
        }
        if (Array.isArray(data.abilityRuns)) {
          state.abilityRuns = data.abilityRuns;
        }
        if (typeof data.memoryScan === "string") {
          state.memoryScan = data.memoryScan;
        }
        const livePatch = data.live && typeof data.live === "object" ? data.live : data;
        const { tracks: incomingTracks, services: incomingServices, ...restPatch } = livePatch;
        state.live = { ...state.live, ...restPatch };
        if (incomingServices && typeof incomingServices === "object") {
          state.live.services = { ...(state.live.services || {}), ...incomingServices };
        }
        if (incomingTracks && typeof incomingTracks === "object") {
          for (const k of ["engine", "client", "site"]) {
            if (incomingTracks[k]) mergeTrackLive(k, incomingTracks[k]);
          }
        }
      }
      state.syncMode = "live";
      state.lastSyncAt = Date.now();
      updateSyncPill();
      notifyTabsLive();
      if (force) toast("已刷新实时状态");
      return true;
    } catch (_) {
      state.syncMode = "stale";
      updateSyncPill();
      if (force) toast("实时服务暂不可达，已保留当前数据");
      return false;
    }
  }

  if (state.dirHandle) {
    try {
      await readLocalRepo(state.dirHandle);
      updateSyncPill();
      notifyTabsLive();
      if (force) toast("已重新读取本地仓库");
      return true;
    } catch (_) {
      state.syncMode = "stale";
      updateSyncPill();
      if (force) toast("读取本地仓库失败，请重新连接");
      return false;
    }
  }

  state.syncMode = "snapshot";
  updateSyncPill();
  if (force) {
    toast("当前为静态快照模式，可点击“连接本地仓库”或使用 Axon-Live.cmd");
  }
  return false;
}

/* --- Global Actions & Event Delegation --- */

function showHelpModal() {
  openModal(
    "使用说明与同步模式",
    `<div class="stack" style="display:grid;gap:12px;">` +
      `<p>本看板为三线并行单文件离线/实时双模控制中心，顶部「三线主页」下包含 <strong>三线并行总控</strong>、<strong>① 引擎线 (axon-rs)</strong>、<strong>② 客户端线 (axon-soma)</strong>、<strong>③ 官网线 (axon-soma-site)</strong> 三个独立主页，同时保留架构、健康、Soma Harness、迭代与历史档案视图。</p>` +
      `<ul style="margin:0;padding-left:18px;display:grid;gap:6px;">` +
        `<li><strong>静态快照模式</strong>：直接双击打开 HTML，完整展示构建时三仓快照数据。</li>` +
        `<li><strong>本地父目录连接</strong>：在桌面 Chrome / Edge 中点击「连接本地」选择父目录 <code>D:\\DSH program</code>（或单个仓库），自动读取三仓 Git HEAD、提交历史与官网 JSON 指标。</li>` +
        `<li><strong>Axon-Live 三仓实时模式</strong>：运行 <code>Axon-Live.cmd</code> 启动本地安全服务，每 15 秒自动同步三仓提交、未提交文件、:4771/:4780 存活与记忆流水。</li>` +
        `<li><strong>快速交接</strong>：点击「复制续开发指令」或导出 Markdown 生成含三线基线的交接摘要。</li>` +
      `</ul>` +
    `</div>`
  );
}

function showProjectModal() {
  const meta = APP.meta || {};
  const totals = (APP.architecture && APP.architecture.totals) || {};
  const head = state.live.head || meta.commit || "—";
  const branch = state.live.branch || meta.branch || "—";
  openModal(
    "项目信息与快照元数据",
    `<dl style="display:grid;grid-template-columns:auto 1fr;gap:8px 16px;margin:0;">` +
      `<dt class="muted">项目</dt><dd style="margin:0"><strong>${esc(meta.project || "Axon Rust")}</strong></dd>` +
      `<dt class="muted">分支 / HEAD</dt><dd style="margin:0"><code>${esc(branch)}</code> @ <code>${esc(head)}</code></dd>` +
      `<dt class="muted">版本描述</dt><dd style="margin:0"><code>${esc(meta.describe || "—")}</code></dd>` +
      `<dt class="muted">Rust 版本</dt><dd style="margin:0">${esc((APP.architecture && APP.architecture.edition) || "Edition 2024")}</dd>` +
      `<dt class="muted">代码规模</dt><dd style="margin:0">${esc(totals.crates ?? "—")}${totals.somaCrates ? ` + ${esc(totals.somaCrates)} Soma` : ""} Crates · ${esc(fmtNum(totals.prodLines ?? totals.prodLoc ?? totals.productionLines ?? "—"))} 生产行</dd>` +
      `<dt class="muted">快照生成</dt><dd style="margin:0">${esc(fmtStamp(meta.builtAt || meta.evaluatedAt || meta.generatedAt || meta.updatedAt))}</dd>` +
      `<dt class="muted">当前模式</dt><dd style="margin:0">${esc(state.syncMode)}</dd>` +
    `</dl>`
  );
}

function handleAction(action) {
  switch (action) {
    case "help":
      showHelpModal();
      break;
    case "refresh":
      refreshLive(true);
      break;
    case "connect":
      connectRepo();
      break;
    case "close":
      closeModal();
      break;
    case "handoff":
      copyText(handoffText());
      break;
    case "export":
      saveMarkdownExport();
      break;
    case "project":
      showProjectModal();
      break;
    default:
      break;
  }
}

let _delegationBound = false;
function bindGlobalDelegation() {
  if (_delegationBound) return;
  _delegationBound = true;

  document.addEventListener("click", ev => {
    const target = ev.target instanceof Element ? ev.target : null;
    if (!target) return;

    const actionEl = target.closest("[data-action]");
    if (actionEl) {
      ev.preventDefault();
      handleAction(actionEl.dataset.action);
      return;
    }

    const copyEl = target.closest("[data-copy]");
    if (copyEl) {
      ev.preventDefault();
      let payload = copyEl.dataset.copy;
      if (!payload) {
        const box = copyEl.closest(".cmd-box");
        const code = box && box.querySelector("code");
        payload = code ? code.textContent : "";
      }
      if (payload) copyText(payload);
      return;
    }

    const goSubEl = target.closest("[data-go-sub]");
    if (goSubEl) {
      ev.preventDefault();
      const raw = goSubEl.dataset.goSub || "";
      const sep = raw.indexOf(":");
      const tab = sep >= 0 ? raw.slice(0, sep) : raw;
      const sub = sep >= 0 ? raw.slice(sep + 1) : "";
      navigate(tab, sub);
      return;
    }

    const navEl = target.closest("[data-nav]");
    if (navEl) {
      ev.preventDefault();
      navigate(navEl.dataset.nav, navEl.dataset.sub || "");
    }
  });
}

let _pollTimer = null;
function boot() {
  const meta = APP.meta || {};
  put("metaCommit", meta.commit || "");
  put("metaDescribe", meta.describe || "");
  put("metaUpdated", fmtStamp(meta.builtAt || meta.evaluatedAt || meta.generatedAt || meta.updatedAt));
  put(
    "footStamp",
    [meta.commit ? `HEAD ${meta.commit}` : "", meta.describe || meta.version || "", meta.evaluatedAt || fmtStamp(meta.builtAt)]
      .filter(Boolean)
      .join(" · ")
  );

  const dlg = $("modal");
  if (dlg) {
    dlg.addEventListener("click", ev => {
      if (ev.target === dlg) closeModal();
    });
  }

  bindGlobalDelegation();
  window.addEventListener("hashchange", applyRoute);

  updateSyncPill();
  applyRoute();

  if (state.server) {
    refreshLive(false);
    if (!_pollTimer) {
      _pollTimer = setInterval(() => {
        if (!document.hidden) refreshLive(false);
      }, 15000);
    }
  } else {
    restoreRepoHandle();
  }
}
