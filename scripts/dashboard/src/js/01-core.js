/* 01-core.js — Two-tier Three-Domain Router, shared utilities, live sync & global delegation */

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

const fmtCode = s => esc(s).replace(/\x60([^\x60]+)\x60/g, "<code>$1</code>");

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

function classifyIterationTrack(ev) {
  if (!ev) return "engine";
  const blob = `${ev.area || ""} ${ev.title || ""} ${ev.change || ""} ${ev.ref || ""}`.toLowerCase();
  if (/axon-soma-site|axonsoma\.com|官网|leaderboard\.v1|releases\.json|publish_site_data|i18n\.js|og-card|nginx-soma/.test(blob)) return "site";
  if (/axon-soma|soma-core|soma-tui|soma-desktop|soma harness|eval_suite|harnesstax|head_to_head|\bsoma\b/.test(blob)) return "client";
  return "engine";
}

let _toastTimer = null;
function toast(msg) {
  const el = $("toast");
  if (!el) return;
  el.textContent = String(msg ?? "");
  el.hidden = false;
  if (_toastTimer) clearTimeout(_toastTimer);
  _toastTimer = setTimeout(() => {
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

const PANELS = ["overview", "architecture", "client-arch", "site-arch", "quality", "soma", "client-charts", "journal", "archive"];

const DOMAIN_CONFIG = {
  hub: {
    title: "AXON 全景门户",
    tag: "三域总览",
    sub: "引擎核 · 客户端 · 官网 协同视图",
    defaultPage: "overview",
    pages: [
      { id: "overview", label: "三大主页总览", panel: "overview", makeArg: () => "hub", badge: () => "3 域" },
      { id: "ideas", label: "初心、想法地图与试算", panel: "journal", makeArg: v => ({ mode: "ideas", view: v || "" }), badge: () => `${(APP.ideas && Array.isArray(APP.ideas.journal) ? APP.ideas.journal.length : 76)}` },
      { id: "iterations", label: "三线全量迭代", panel: "journal", makeArg: () => ({ mode: "iterations", track: "all" }), badge: () => `${uniqueLatestIterations(state.iterations).length}` }
    ]
  },
  engine: {
    title: "引擎核 · Axon Rust",
    tag: "引擎核",
    repoKey: "engine",
    defaultPage: "overview",
    pages: [
      { id: "overview", label: "引擎概览", panel: "overview", makeArg: () => "engine" },
      { id: "arch", label: "引擎架构", panel: "architecture", makeArg: v => v || "layers", badge: () => `${(APP.architecture && APP.architecture.totals && APP.architecture.totals.crates) || 12} Crates` },
      { id: "quality", label: "健康与 17 维", panel: "quality", makeArg: v => v || "overview", badge: () => `${(APP.health && APP.health.overallScore) || "91.5"}` },
      { id: "iterations", label: "引擎迭代", panel: "journal", makeArg: () => ({ mode: "iterations", track: "engine" }), badge: () => `${countIterationsFor("engine")}` },
      { id: "archive", label: "验收与版本档案", panel: "archive", makeArg: v => v || "rounds", badge: () => `${(APP.archive && Array.isArray(APP.archive.versions) ? APP.archive.versions.length : 32)} 版` }
    ]
  },
  client: {
    title: "客户端 · Axon Soma",
    tag: "客户端",
    repoKey: "client",
    defaultPage: "overview",
    pages: [
      { id: "overview", label: "客户端概览", panel: "overview", makeArg: () => "client" },
      { id: "arch", label: "客户端架构", panel: "client-arch", makeArg: v => v || "layers", badge: () => `${((APP.architecture && APP.architecture.clientRepo && Array.isArray(APP.architecture.clientRepo.crates)) ? APP.architecture.clientRepo.crates.length : 13)} Crates` },
      { id: "harness", label: "Harness 14 维评测", panel: "soma", makeArg: v => v || "peers", badge: () => `${(APP.somaHarness && APP.somaHarness.meta && APP.somaHarness.meta.overallScore) || "84.2"}` },
      { id: "charts", label: "迭代数据图", panel: "client-charts", makeArg: v => v || "all", badge: () => { const s = APP.somaHarness && APP.somaHarness.iterationSeries; return (s && s.latestWave) || "W12.1"; } },
      { id: "iterations", label: "客户端迭代", panel: "journal", makeArg: () => ({ mode: "iterations", track: "client" }), badge: () => `${countIterationsFor("client")}` }
    ]
  },
  site: {
    title: "官网 · axonsoma.com",
    tag: "官网",
    repoKey: "site",
    defaultPage: "overview",
    pages: [
      { id: "overview", label: "官网概览", panel: "overview", makeArg: () => "site" },
      { id: "arch", label: "官网架构", panel: "site-arch", makeArg: v => v || "layers", badge: () => "4 层静态" },
      { id: "data", label: "榜单与四平台分发", panel: "overview", makeArg: () => "site-data", badge: () => "H2H · 4 端" },
      { id: "iterations", label: "官网迭代", panel: "journal", makeArg: () => ({ mode: "iterations", track: "site" }), badge: () => `${countIterationsFor("site")}` }
    ]
  }
};

const LEGACY_ROUTE_MAP = {
  home: ["hub", "overview", ""],
  all: ["hub", "overview", ""],
  tracks: ["hub", "overview", ""],
  overview: ["hub", "overview", ""],
  "overview:all": ["hub", "overview", ""],
  "overview:engine": ["engine", "overview", ""],
  "overview:client": ["client", "overview", ""],
  "overview:site": ["site", "overview", ""],
  engine: ["engine", "overview", ""],
  client: ["client", "overview", ""],
  site: ["site", "overview", ""],
  architecture: ["engine", "arch", "layers"],
  currentArch: ["engine", "arch", "layers"],
  "architecture:layers": ["engine", "arch", "layers"],
  "architecture:pipeline": ["engine", "arch", "pipeline"],
  "architecture:dag": ["engine", "arch", "dag"],
  "architecture:compare": ["engine", "arch", "compare"],
  "architecture:client": ["client", "arch", "layers"],
  quality: ["engine", "quality", "overview"],
  health: ["engine", "quality", "overview"],
  abilities: ["engine", "quality", "abilities"],
  "quality:overview": ["engine", "quality", "overview"],
  "quality:abilities": ["engine", "quality", "abilities"],
  "quality:peers": ["engine", "quality", "peers"],
  soma: ["client", "harness", "peers"],
  somaPeers: ["client", "harness", "peers"],
  harness: ["client", "harness", "peers"],
  "soma:peers": ["client", "harness", "peers"],
  "soma:overview": ["client", "harness", "overview"],
  "soma:dims": ["client", "harness", "dims"],
  "client-charts": ["client", "charts", "all"],
  charts: ["client", "charts", "all"],
  journal: ["hub", "iterations", ""],
  iterations: ["hub", "iterations", ""],
  "journal:iterations": ["hub", "iterations", ""],
  ideas: ["hub", "ideas", ""],
  "journal:ideas": ["hub", "ideas", ""],
  "journal:calc": ["hub", "ideas", "calc"],
  archive: ["engine", "archive", "rounds"],
  rounds: ["engine", "archive", "rounds"],
  versions: ["engine", "archive", "versions"],
  records: ["engine", "archive", "records"],
  "archive:rounds": ["engine", "archive", "rounds"],
  "archive:versions": ["engine", "archive", "versions"],
  "archive:records": ["engine", "archive", "records"]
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
  route: { domain: "hub", page: "overview", view: "", panel: "overview" },
  lastSyncAt: null
};

function getTrackData(key) {
  const live = (state.live.tracks && state.live.tracks[key]) || null;
  const base = (APP.tracks && APP.tracks.items && APP.tracks.items[key]) || {};
  if (!live) return { ...base, id: key, metrics: base.metrics || {} };
  return { ...base, ...live, id: key, metrics: { ...(base.metrics || {}), ...(live.metrics || {}) } };
}

function uniqueLatestIterations(list) {
  const items = Array.isArray(list) ? list : [];
  const byId = new Map();
  for (let i = 0; i < items.length; i++) {
    const ev = items[i];
    if (!ev || !ev.id) continue;
    const prev = byId.get(ev.id);
    if (!prev || (Date.parse(ev.time || 0) || 0) >= (Date.parse(prev.time || 0) || 0)) {
      byId.set(ev.id, ev);
    }
  }
  return Array.from(byId.values()).sort((a, b) => (Date.parse(b.time || 0) || 0) - (Date.parse(a.time || 0) || 0));
}

function countIterationsFor(trackKey) {
  const list = uniqueLatestIterations(state.iterations);
  if (!trackKey || trackKey === "all") return list.length;
  return list.filter(ev => classifyIterationTrack(ev) === trackKey).length;
}

function registerTab(name, api) {
  if (!name || !api) return;
  _tabRegistry[name] = (typeof api === "function") ? { render: api, onLive: null, onShow: null } : api;
}

function parseRoute(rawInput) {
  let clean = String(rawInput ?? location.hash ?? "").replace(/^#\/?/, "").trim();
  try { clean = decodeURIComponent(clean); } catch (_) { /* keep raw */ }
  if (!clean) return { domain: "hub", page: "overview", view: "" };

  if (Object.prototype.hasOwnProperty.call(LEGACY_ROUTE_MAP, clean)) {
    const [d, p, v] = LEGACY_ROUTE_MAP[clean];
    return { domain: d, page: p, view: v };
  }

  const normalized = clean.replace(/^([a-zA-Z]+):([a-zA-Z0-9_-]+)$/, "$1/$2");
  if (Object.prototype.hasOwnProperty.call(LEGACY_ROUTE_MAP, clean.replace("/", ":"))) {
    const [d, p, v] = LEGACY_ROUTE_MAP[clean.replace("/", ":")];
    return { domain: d, page: p, view: v };
  }

  if (/^milestone-[0-9a-fA-F]+$/i.test(clean)) {
    window._pendingMilestone = clean;
    return { domain: "engine", page: "archive", view: "versions" };
  }

  const slashIdx = normalized.indexOf("/");
  const first = slashIdx >= 0 ? normalized.slice(0, slashIdx) : normalized;
  const rest = slashIdx >= 0 ? normalized.slice(slashIdx + 1) : "";

  if (Object.prototype.hasOwnProperty.call(DOMAIN_CONFIG, first)) {
    const cfg = DOMAIN_CONFIG[first];
    const colonIdx = rest.indexOf(":");
    const rawPage = colonIdx >= 0 ? rest.slice(0, colonIdx) : rest;
    const view = colonIdx >= 0 ? rest.slice(colonIdx + 1) : "";
    const matched = cfg.pages.find(p => p.id === rawPage) || cfg.pages[0];
    return { domain: first, page: matched.id, view };
  }

  return { domain: "hub", page: "overview", view: "" };
}

function formatRouteHash(domain, page, view) {
  const cfg = DOMAIN_CONFIG[domain] || DOMAIN_CONFIG.hub;
  const matched = cfg.pages.find(p => p.id === page) || cfg.pages[0];
  return `#${domain}/${matched.id}${view ? ":" + view : ""}`;
}

function formatNavTrackBadge(key) {
  const t = getTrackData(key);
  if (t.online === false) return { text: "离线", cls: "warn" };
  const parts = [];
  let cls = "ok";
  if (t.ahead > 0) { parts.push(`+${t.ahead}未推`); cls = "warn"; }
  if (t.dirty > 0) { parts.push(`${t.dirty}改`); cls = "warn"; }
  if (parts.length) return { text: parts.join("·"), cls };
  if (t.head) return { text: String(t.head).slice(0, 7), cls: "ok" };
  return { text: key === "site" ? "静态门户" : `v${(t.metrics && t.metrics.version) || "0.1"}`, cls: "" };
}

function updateDomainChrome() {
  const { domain, page } = state.route;
  document.body.dataset.domain = domain;

  document.querySelectorAll("[data-domain-nav]").forEach(el => {
    const active = el.dataset.domainNav === domain;
    if (active) el.setAttribute("aria-current", "page");
    else el.removeAttribute("aria-current");
  });

  for (const key of ["engine", "client", "site"]) {
    const badgeEl = $(`navBadge-${key}`);
    if (badgeEl) {
      const b = formatNavTrackBadge(key);
      badgeEl.textContent = b.text;
      badgeEl.className = `domain-meta${b.cls ? " " + b.cls : ""}`;
    }
  }

  const svc = state.live.services || {};
  const svcWrap = $("topSvcWrap");
  if (svcWrap) {
    const hasSvc = typeof svc.pool4771 === "boolean" || typeof svc.soma4780 === "boolean";
    svcWrap.hidden = !hasSvc;
    if (hasSvc) {
      svcWrap.innerHTML =
        `<span class="svc-pill ${svc.pool4771 ? "up" : ""}" title="引擎核 :4771 算力池与沙箱服务"><span class="sdot"></span>:4771 ${svc.pool4771 ? "UP" : "OFF"}</span>` +
        `<span class="svc-pill ${svc.soma4780 ? "up" : ""}" title="客户端 :4780 会话桥服务"><span class="sdot"></span>:4780 ${svc.soma4780 ? "UP" : "OFF"}</span>`;
    }
  }

  const cfg = DOMAIN_CONFIG[domain] || DOMAIN_CONFIG.hub;
  const subbar = $("domainSubbar");
  if (!subbar) return;

  let gitInfo = cfg.sub || "";
  if (cfg.repoKey) {
    const t = getTrackData(cfg.repoKey);
    const repoLabel = t.repoName || cfg.repoKey;
    const sha = t.head ? String(t.head).slice(0, 7) : "—";
    gitInfo = `${repoLabel} · ${t.branch || "main"}@${sha}`;
  }

  subbar.innerHTML =
    `<div class="subbar-crumb">` +
      `<span class="subbar-tag">${domain !== "hub" ? `<span class="domain-dot ${esc(domain)}" aria-hidden="true"></span>` : ""}${esc(cfg.tag)}</span>` +
      `<span class="subbar-git">${esc(gitInfo)}</span>` +
    `</div>` +
    `<nav class="subbar-nav" aria-label="${esc(cfg.title)} 子页导航">` +
      cfg.pages.map(p => {
        const isCur = p.id === page;
        const badgeTxt = typeof p.badge === "function" ? p.badge() : "";
        return `<a href="${esc(formatRouteHash(domain, p.id, ""))}" class="subbar-link" data-route="${esc(`${domain}/${p.id}`)}"${isCur ? ' aria-current="page"' : ""}>` +
          `<span>${esc(p.label)}</span>` +
          (badgeTxt ? `<span class="subbar-count">${esc(badgeTxt)}</span>` : "") +
        `</a>`;
      }).join("") +
    `</nav>`;

  const activeLink = subbar.querySelector('.subbar-link[aria-current="page"]');
  if (activeLink && typeof activeLink.scrollIntoView === "function") {
    try { activeLink.scrollIntoView({ block: "nearest", inline: "nearest" }); } catch (_) { /* ignore */ }
  }
}

function applyRoute() {
  const parsed = parseRoute(location.hash);
  const cfg = DOMAIN_CONFIG[parsed.domain] || DOMAIN_CONFIG.hub;
  const pageDef = cfg.pages.find(p => p.id === parsed.page) || cfg.pages[0];
  const prevKey = `${state.route.domain}/${state.route.page}`;
  const nextKey = `${parsed.domain}/${pageDef.id}`;

  state.route = {
    domain: parsed.domain,
    page: pageDef.id,
    view: parsed.view,
    panel: pageDef.panel
  };

  updateDomainChrome();

  for (const name of PANELS) {
    const panelEl = $(`tab-${name}`);
    if (panelEl) {
      const hide = name !== pageDef.panel;
      panelEl.hidden = hide;
      panelEl.classList.toggle("hidden", hide);
    }
  }

  const api = _tabRegistry[pageDef.panel];
  const renderArg = typeof pageDef.makeArg === "function" ? pageDef.makeArg(parsed.view) : parsed.view;
  if (api && typeof api.render === "function") {
    api.render(renderArg);
  }
  if (api && typeof api.onShow === "function") {
    api.onShow(renderArg);
  }

  if (prevKey !== nextKey && typeof window.scrollTo === "function") {
    window.scrollTo({ top: 0, behavior: "instant" });
  }
}

function navigate(targetOrTab, sub = "") {
  const combined = sub ? `${targetOrTab}${String(targetOrTab).includes("/") ? ":" : ":"}${sub}` : String(targetOrTab || "");
  const parsed = parseRoute(combined);
  const nextHash = formatRouteHash(parsed.domain, parsed.page, parsed.view);
  if (location.hash !== nextHash) {
    location.hash = nextHash;
  } else {
    applyRoute();
  }
}

function handoffText() {
  const meta = APP.meta || {};
  const health = APP.health || {};
  const latest = uniqueLatestIterations(state.iterations)[0] || null;
  const tSum = ["engine", "client", "site"].map(k => {
    const t = getTrackData(k);
    if (!t) return null;
    const tag = t.ahead ? ` +${t.ahead}未推` : "";
    const dirty = t.dirty != null ? ` · ${t.dirty}改` : "";
    return `- **${t.shortName || k}** (\`${t.repoName || k}\`): \`${t.branch || "main"}\` @ \`${t.head || "—"}\`${tag}${dirty}`;
  }).filter(Boolean);
  const lines = [
    `# Axon 三域并行续开发交接`,
    ``,
    ...tSum,
    `- **引擎核健康**: ${health.overallScore ?? "—"} / ${health.grade ?? "—"} — ${health.verdict || ""}`,
    `- **同步状态**: ${state.syncMode} (${fmtStamp(state.lastSyncAt || meta.builtAt || meta.evaluatedAt)})`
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
      if (!db.objectStoreNames.contains(IDB_STORE)) db.createObjectStore(IDB_STORE);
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
    for (let i = 0; i < parts.length - 1; i++) dir = await dir.getDirectoryHandle(parts[i]);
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
          files.push({ path: rel, size: f.size, modified: new Date(f.lastModified).toISOString() });
        } catch (_) {
          files.push({ path: rel, size: 0, modified: "" });
        }
      }
    }
  }
  try {
    const cratesDir = await rootHandle.getDirectoryHandle("crates");
    await walk(cratesDir, "crates");
  } catch (_) { /* crates/ optional */ }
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
          runs.push({ name, size: f.size, modified: new Date(f.lastModified).toISOString() });
        } catch (_) {
          runs.push({ name, size: 0, modified: "" });
        }
      } else if (entry.kind === "directory") {
        runs.push({ name, kind: "directory", modified: "" });
      }
    }
  } catch (_) { /* optional */ }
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
  const cur = getTrackData(kind);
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
      `<p class="muted">请使用桌面版 Chrome / Edge 打开，或运行 <code>Axon-Live.cmd</code> 开启三域实时同步服务。</p>`
    );
    return;
  }
  try {
    const handle = await window.showDirectoryPicker({ id: "axon-rs-repo", mode: "read" });
    state.dirHandle = handle;
    try { await saveDirHandle(handle); } catch (_) { /* private mode */ }
    await readLocalRepo(handle);
    updateSyncPill();
    updateDomainChrome();
    notifyTabsLive();
    toast(`已连接本地目录：${handle.name}`);
  } catch (err) {
    if (err && err.name === "AbortError") return;
    toast(`连接本地目录失败：${err && err.message ? err.message : "未知错误"}`);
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
    updateDomainChrome();
    notifyTabsLive();
  } catch (_) { /* keep snapshot mode */ }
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
  updateDomainChrome();
  for (const name of PANELS) {
    const api = _tabRegistry[name];
    if (api && typeof api.onLive === "function") {
      try { api.onLive(state); } catch (_) { /* isolate */ }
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
        if (Array.isArray(data.iterations)) state.iterations = data.iterations;
        if (Array.isArray(data.abilityRuns)) state.abilityRuns = data.abilityRuns;
        if (typeof data.memoryScan === "string") state.memoryScan = data.memoryScan;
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
      if (force) toast("已刷新三域实时状态");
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
  if (force) toast("当前为静态快照模式，可点击“连接本地”或运行 Axon-Live.cmd");
  return false;
}

function showHelpModal() {
  openModal(
    "三域独立架构与同步说明",
    `<div class="stack">` +
      `<p>本看板按物理仓库与职责边界划分为 <strong>三大独立主页</strong>，每个主页下拥有对称的专属子页体系，互不混排：</p>` +
      `<ul style="margin:0;padding-left:18px;display:grid;gap:7px;">` +
        `<li><strong>① 引擎核（axon-rs）</strong>：引擎概览 · 纯引擎六层/Mission/12-Crate 架构 · 健康与 17 维评测 · 引擎迭代 · 四轮验收与版本档案。</li>` +
        `<li><strong>② 客户端（axon-soma）</strong>：客户端概览 · 双端同核与 13-Crate 客户端架构（含 :4780↔:4771 协议边界） · Harness 14 维与 HF 同行矩阵 · 客户端迭代。</li>` +
        `<li><strong>③ 官网（axonsoma.com）</strong>：官网概览 · 零构建双语静态门户与 Commit-Reveal 发布管线架构 · 榜单与四平台分发矩阵 · 官网迭代。</li>` +
        `<li><strong>AXON 全景总览</strong>：左上角品牌入口，提供三域协同门户、项目初心/想法脉络图与省钱试算器。</li>` +
      `</ul>` +
      `<p class="small muted">支持直接双击离线查阅、桌面 Chrome/Edge 连接父目录 <code>D:\\DSH program</code>，或运行 <code>Axon-Live.cmd</code> 开启 15 秒实时同步。</p>` +
    `</div>`
  );
}

function handleAction(action) {
  switch (action) {
    case "help": showHelpModal(); break;
    case "refresh": refreshLive(true); break;
    case "connect": connectRepo(); break;
    case "close": closeModal(); break;
    case "handoff": copyText(handoffText()); break;
    case "export": saveMarkdownExport(); break;
    default: break;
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

    const routeEl = target.closest("[data-route]");
    if (routeEl) {
      ev.preventDefault();
      navigate(routeEl.dataset.route || "");
      return;
    }

    const goSubEl = target.closest("[data-go-sub]");
    if (goSubEl) {
      ev.preventDefault();
      navigate(goSubEl.dataset.goSub || "");
      return;
    }

    const domNavEl = target.closest("[data-domain-nav]");
    if (domNavEl) {
      ev.preventDefault();
      const dom = domNavEl.dataset.domainNav || "hub";
      navigate(`${dom}/overview`);
    }
  });
}

let _pollTimer = null;
function boot() {
  const meta = APP.meta || {};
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
